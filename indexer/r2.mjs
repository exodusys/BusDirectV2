// Accès à R2 depuis GitHub Actions (API compatible S3), avec une interface simple get/head/put/list/delete.
import { S3Client, GetObjectCommand, PutObjectCommand, HeadObjectCommand, ListObjectsV2Command, DeleteObjectsCommand, CreateMultipartUploadCommand, UploadPartCommand, CompleteMultipartUploadCommand, AbortMultipartUploadCommand } from '@aws-sdk/client-s3';
import { mkdirSync, writeFileSync, existsSync, statSync, createReadStream, rmSync } from 'node:fs';
import { dirname } from 'node:path';
import { Readable } from 'node:stream';
import { createBrotliDecompress } from 'node:zlib'; /* v384 */

export async function r2Bucket(bucketName) {
  const clean = (v) => String(v || '').replace(/\s+/g, '');
  const raw = clean(process.env.R2_ACCOUNT_ID), R2_ACCESS_KEY_ID = clean(process.env.R2_ACCESS_KEY_ID), R2_SECRET_ACCESS_KEY = clean(process.env.R2_SECRET_ACCESS_KEY);
  const R2_BUCKET = clean(bucketName || process.env.R2_BUCKET) || 'busdirect-gtfs';
  if (!raw || !R2_ACCESS_KEY_ID || !R2_SECRET_ACCESS_KEY) throw new Error('Secrets R2_ACCOUNT_ID, R2_ACCESS_KEY_ID et R2_SECRET_ACCESS_KEY manquants');
  // Accepte l'Account ID seul ou l'URL complète « https://<id>.r2.cloudflarestorage.com »
  const id = (raw.match(/[0-9a-f]{32}/i) || [])[0];
  if (!id) throw new Error('R2_ACCOUNT_ID invalide : il faut l’Account ID Cloudflare (32 caractères hexadécimaux), pas le nom du compte ni le token.');
  if (R2_ACCESS_KEY_ID.length !== 32) console.warn('⚠ R2_ACCESS_KEY_ID ne fait pas 32 caractères : vérifie que c’est bien l’« Access Key ID » du token R2.');
  if (R2_SECRET_ACCESS_KEY.length !== 64) console.warn('⚠ R2_SECRET_ACCESS_KEY ne fait pas 64 caractères : vérifie que c’est bien le « Secret Access Key ».');
  const endpoint = `https://${id}.r2.cloudflarestorage.com`;
  console.log('R2 : compte ' + id.slice(0, 4) + '…' + id.slice(-4) + ', bucket ' + R2_BUCKET);
  // Connexions gardées ouvertes et nombreuses : des dizaines d'envois simultanés sans renégocier TLS à chaque fichier
  let requestHandler;
  try {
    const { NodeHttpHandler } = await import('@smithy/node-http-handler');
    const https = await import('node:https');
    requestHandler = new NodeHttpHandler({ httpsAgent: new https.Agent({ keepAlive: true, maxSockets: 96 }), connectionTimeout: 30000, requestTimeout: 120000 }); // 96 connexions (réglage des versions rapides) ; au-delà, R2 refuse d'en ouvrir à temps
  } catch (e) { console.warn('Gestionnaire HTTP par défaut (' + e.message + ')'); }
  const s3 = new S3Client({ region: 'auto', endpoint, forcePathStyle: true, maxAttempts: 4, /* v384 : moins de réessais en série sur erreur (le SDK espace déjà les tentatives) */ ...(requestHandler ? { requestHandler } : {}),
    credentials: { accessKeyId: R2_ACCESS_KEY_ID, secretAccessKey: R2_SECRET_ACCESS_KEY } });
  const Bucket = R2_BUCKET;
  const notFound = (e) => e?.$metadata?.httpStatusCode === 404 || e?.name === 'NoSuchKey' || e?.name === 'NotFound';
  const wrap = (r) => {
    let body = r.Body.transformToWebStream();
    if (r.ContentEncoding === 'gzip') body = body.pipeThrough(new DecompressionStream('gzip')); // anciens fichiers gzip
    else if (r.ContentEncoding === 'br') { /* v384 : décompression Brotli asynchrone en flux (avant : brotliDecompressSync bloquait toute la boucle sur les gros fichiers) */
      body = Readable.toWeb(Readable.fromWeb(body).pipe(createBrotliDecompress())); }
    return { body, size: r.ContentLength, httpEtag: r.ETag, httpMetadata: { contentType: r.ContentType, contentEncoding: r.ContentEncoding }, customMetadata: r.Metadata || {}, arrayBuffer: () => new Response(body).arrayBuffer(), text: () => new Response(body).text(), json: () => new Response(body).json() };
  };
  const toBuf = async (v) => typeof v === 'string' ? Buffer.from(v) : v instanceof ReadableStream ? Buffer.from(await new Response(v).arrayBuffer()) : Buffer.from(v instanceof ArrayBuffer ? new Uint8Array(v) : v);
  // Copie locale des fichiers GTFS sur le disque du runner : l'indexation les lit sur place au lieu de les retélécharger depuis R2
  const LOCAL = '/tmp/r2cache/' + Bucket + '/', loc = (k) => LOCAL + k, isLocal = (k) => k.startsWith('gtfs/');
  const localObj = (k, range) => {
    const size = statSync(loc(k)).size, start = range ? range.offset ?? Math.max(0, size - range.suffix) : 0, end = range ? (range.length != null ? start + range.length - 1 : size - 1) : size - 1;
    const body = () => Readable.toWeb(createReadStream(loc(k), { start, end, highWaterMark: 1 << 20 }));
    const b = body();
    return { body: b, size, httpMetadata: {}, customMetadata: {}, arrayBuffer: () => new Response(b).arrayBuffer(), text: () => new Response(b).text(), json: () => new Response(b).json() };
  };
  // Envoi en plusieurs morceaux simultanés pour les gros fichiers (bien plus rapide qu'un seul envoi)
  const PART = 16 * 1024 * 1024;
  async function multipart(Key, buf, opts) {
    const { UploadId } = await s3.send(new CreateMultipartUploadCommand({ Bucket, Key, ContentType: opts.httpMetadata?.contentType || 'application/octet-stream', Metadata: opts.customMetadata }));
    try {
      const n = Math.ceil(buf.length / PART), parts = new Array(n); let i = 0;
      await Promise.all([...Array(Math.min(8, n))].map(async () => { while (i < n) { const j = i++;
        const r = await s3.send(new UploadPartCommand({ Bucket, Key, UploadId, PartNumber: j + 1, Body: buf.subarray(j * PART, Math.min(buf.length, (j + 1) * PART)) }));
        parts[j] = { ETag: r.ETag, PartNumber: j + 1 }; } }));
      await s3.send(new CompleteMultipartUploadCommand({ Bucket, Key, UploadId, MultipartUpload: { Parts: parts } }));
    } catch (e) { await s3.send(new AbortMultipartUploadCommand({ Bucket, Key, UploadId })).catch(() => {}); throw e; }
  }
  return {
    async head(Key) {
      if (isLocal(Key) && existsSync(loc(Key))) return { size: statSync(loc(Key)).size }; try { const r = await s3.send(new HeadObjectCommand({ Bucket, Key })); return { size: r.ContentLength, httpEtag: r.ETag, httpMetadata: { contentType: r.ContentType, contentEncoding: r.ContentEncoding }, customMetadata: r.Metadata || {} }; } catch (e) { if (notFound(e)) return null; throw e; } },
    async get(Key, o) {
      if (isLocal(Key) && existsSync(loc(Key))) return localObj(Key, o?.range);
      if (isLocal(Key) && !o?.range) { // premier accès : téléchargé une fois sur le disque, puis lu sur place
        try { const r = await s3.send(new GetObjectCommand({ Bucket, Key })); mkdirSync(dirname(loc(Key)), { recursive: true });
          writeFileSync(loc(Key), Buffer.from(await r.Body.transformToByteArray())); return localObj(Key); } catch (e) { if (notFound(e)) return null; throw e; }
      }
      if (isLocal(Key) && o?.range) { // lecture partielle d'un GTFS pas encore sur le disque : on le rapatrie en entier une seule fois
        const full = await this.get(Key); if (!full) return null; full.body.cancel?.(); return localObj(Key, o.range);
      }
      const Range = o?.range ? `bytes=${o.range.offset}-${o.range.offset + o.range.length - 1}` : undefined;
      try { return wrap(await s3.send(new GetObjectCommand({ Bucket, Key, Range }))); } catch (e) { if (notFound(e)) return null; throw e; }
    },
    async put(Key, v, opts = {}) {
      const buf = await toBuf(v);
      if (isLocal(Key)) { mkdirSync(dirname(loc(Key)), { recursive: true }); writeFileSync(loc(Key), buf); }
      if (buf.length > 4 * PART) return multipart(Key, buf, opts);
      await s3.send(new PutObjectCommand({ Bucket, Key, Body: buf, ContentType: opts.httpMetadata?.contentType || 'application/json', CacheControl: opts.httpMetadata?.cacheControl, ContentEncoding: opts.httpMetadata?.contentEncoding, Metadata: opts.customMetadata }));
    },
    async list({ prefix = '', cursor, limit = 1000 } = {}) {
      const r = await s3.send(new ListObjectsV2Command({ Bucket, Prefix: prefix, ContinuationToken: cursor, MaxKeys: limit }));
      return { objects: (r.Contents || []).map((o) => ({ key: o.Key, size: o.Size })), truncated: !!r.IsTruncated, cursor: r.NextContinuationToken };
    },
    async delete(keys) {
      keys = [].concat(keys);
      for (const k of keys) if (isLocal(k) && existsSync(loc(k))) rmSync(loc(k));
      /* v384 : lots de 1000 supprimés 4 à la fois au lieu d'en série */
      const lots = []; for (let i = 0; i < keys.length; i += 1000) lots.push(keys.slice(i, i + 1000));
      let nx = 0;
      await Promise.all([...Array(Math.min(4, lots.length || 1))].map(async () => {
        while (nx < lots.length) { const r = await s3.send(new DeleteObjectsCommand({ Bucket, Delete: { Objects: lots[nx++].map((Key) => ({ Key })) } }));
          /* v441 : DeleteObjects peut réussir en partie, Errors était ignoré */
          if (r.Errors?.length) throw new Error(r.Errors.length + ' suppression(s) refusée(s) par R2 : ' + r.Errors.slice(0, 3).map((e) => e.Key + ' ' + (e.Code || '')).join(' · ')); }
      }));
    },
  };
}

// Compartiment privé + compartiment public (si R2_PUBLIC_BUCKET est défini) vus comme un seul
export async function r2Buckets() {
  const { routed } = await import('../bucket.js');
  const priv = await r2Bucket(), pubName = String(process.env.R2_PUBLIC_BUCKET || '').trim();
  return routed(priv, pubName ? await r2Bucket(pubName) : null);
}
