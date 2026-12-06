// Accès à R2 depuis GitHub Actions (API compatible S3), avec la même interface que le binding du Worker.
import { S3Client, GetObjectCommand, PutObjectCommand, HeadObjectCommand, ListObjectsV2Command, DeleteObjectsCommand } from '@aws-sdk/client-s3';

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
    requestHandler = new NodeHttpHandler({ httpsAgent: new https.Agent({ keepAlive: true, maxSockets: 96 }), connectionTimeout: 10000, requestTimeout: 60000 });
  } catch (e) { console.warn('Gestionnaire HTTP par défaut (' + e.message + ')'); }
  const s3 = new S3Client({ region: 'auto', endpoint, forcePathStyle: true, maxAttempts: 5, ...(requestHandler ? { requestHandler } : {}),
    credentials: { accessKeyId: R2_ACCESS_KEY_ID, secretAccessKey: R2_SECRET_ACCESS_KEY } });
  const Bucket = R2_BUCKET;
  const notFound = (e) => e?.$metadata?.httpStatusCode === 404 || e?.name === 'NoSuchKey' || e?.name === 'NotFound';
  const wrap = (r) => {
    const body = r.Body.transformToWebStream();
    return { body, size: r.ContentLength, arrayBuffer: () => new Response(body).arrayBuffer(), text: () => new Response(body).text(), json: () => new Response(body).json() };
  };
  const toBuf = async (v) => typeof v === 'string' ? Buffer.from(v) : v instanceof ReadableStream ? Buffer.from(await new Response(v).arrayBuffer()) : Buffer.from(v instanceof ArrayBuffer ? new Uint8Array(v) : v);
  return {
    async head(Key) { try { const r = await s3.send(new HeadObjectCommand({ Bucket, Key })); return { size: r.ContentLength }; } catch (e) { if (notFound(e)) return null; throw e; } },
    async get(Key, o) {
      const Range = o?.range ? `bytes=${o.range.offset}-${o.range.offset + o.range.length - 1}` : undefined;
      try { return wrap(await s3.send(new GetObjectCommand({ Bucket, Key, Range }))); } catch (e) { if (notFound(e)) return null; throw e; }
    },
    async put(Key, v, opts = {}) {
      await s3.send(new PutObjectCommand({ Bucket, Key, Body: await toBuf(v), ContentType: opts.httpMetadata?.contentType || 'application/json', Metadata: opts.customMetadata }));
    },
    async list({ prefix = '', cursor, limit = 1000 } = {}) {
      const r = await s3.send(new ListObjectsV2Command({ Bucket, Prefix: prefix, ContinuationToken: cursor, MaxKeys: limit }));
      return { objects: (r.Contents || []).map((o) => ({ key: o.Key, size: o.Size })), truncated: !!r.IsTruncated, cursor: r.NextContinuationToken };
    },
    async delete(keys) {
      keys = [].concat(keys);
      for (let i = 0; i < keys.length; i += 1000)
        await s3.send(new DeleteObjectsCommand({ Bucket, Delete: { Objects: keys.slice(i, i + 1000).map((Key) => ({ Key })) } }));
    },
  };
}

// Compartiment privé + compartiment public (si R2_PUBLIC_BUCKET est défini) vus comme un seul
export async function r2Buckets() {
  const { routed } = await import('../bucket.js');
  const priv = await r2Bucket(), pubName = String(process.env.R2_PUBLIC_BUCKET || '').trim();
  return routed(priv, pubName ? await r2Bucket(pubName) : null);
}
