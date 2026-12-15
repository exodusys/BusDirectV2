// Publication des fichiers publics lus directement par l'app sur R2 (aucun Worker).
// Utilisé par GitHub Actions (indexation, adresses, temps réel) et par la page Sources
// après une modification de configuration. env = { BUCKET (routé privé/public), CFG }.
import { getConfig, getStatus } from './refresh.js';

// Décompresse si besoin (gzip/Brotli) puis lit le JSON. Sous Node, le client R2 décompresse déjà.
export async function gunzipJson(o) {
  let u = new Uint8Array(await o.arrayBuffer());
  const enc = o.httpMetadata?.contentEncoding;
  if (u[0] === 0x1f && u[1] === 0x8b) u = await decompress(u, 'gzip');
  else if (enc === 'br' || (u[0] !== 0x7b && u[0] !== 0x5b)) u = await decompress(u, 'brotli');
  return JSON.parse(new TextDecoder().decode(u));
}
async function decompress(u, format) {
  try {
    return new Uint8Array(await new Response(new Blob([u]).stream().pipeThrough(new DecompressionStream(format))).arrayBuffer());
  } catch (e) {
    // Node sans DecompressionStream Brotli : module natif
    const zlib = await import('node:zlib');
    return new Uint8Array(format === 'brotli' ? zlib.brotliDecompressSync(u) : zlib.gunzipSync(u));
  }
}

// Copie publique de la liste des sources (sans clés ni en-têtes privés), de la liste des fichiers de
// recherche, et du fichier de démarrage groupé pub/start.json : il réunit en UN fichier du compartiment
// public tous les petits fichiers lus à l'ouverture (listes, meta.json et fichiers de recherche de chaque
// source, index des pays, manifestes adresses & lieux, couleurs Europe). L'app le lit directement sur R2,
// en une seule demande. Écrits seulement quand quelque chose a changé (empreintes vérifiées par head).
export async function publishPub(env) {
  const [cfg, st] = await Promise.all([getConfig(env), getStatus(env)]);
  const feedsArr = cfg.map(({ auth, headers, ...f }) => f);
  const searchArr = cfg.filter((f) => f.kind === 'static' && st[f.id]?.search).map((f) => ({ id: f.id, c: f.country || '', n: st[f.id].search, at: st[f.id].at }));
  const feeds = JSON.stringify(feedsArr), search = JSON.stringify(searchArr);
  const headKeys = [...cfg.filter((f) => f.kind === 'static').flatMap((f) => [`idx/${f.id}/meta.json`, `idx/${f.id}/search.json`]), 'geo/index.json'];
  const heads = await Promise.all(headKeys.map(async (k) => { const h = await env.BUCKET.head(k).catch(() => null); return k + '=' + (h ? (h.httpEtag || '') + ':' + (h.size || 0) : '-'); }));
  const sig = [feeds, search, ...heads].join('|').split('').reduce((h, c) => (Math.imul(h, 31) + c.charCodeAt(0)) | 0, 0) + ':' + feeds.length + ':' + search.length;
  if ((await env.CFG.get('pub_sig')) === sig) return false;
  // Ancien fichier groupé : ses entrées géographiques sont reprises si leur relecture échoue
  // (décompression Brotli impossible dans certains navigateurs), pour ne jamais publier un groupé incomplet.
  let prevFiles = {};
  try { const po = await env.BUCKET.get('pub/start.json'); if (po) prevFiles = (await gunzipJson(po)).files || {}; } catch {}
  const files = { 'pub/feeds.json': feedsArr, 'pub/search.json': searchArr };
  const readJson = async (k) => { const o = await env.BUCKET.get(k).catch(() => null); return o ? gunzipJson(o).catch(() => null) : null; };
  await Promise.all(cfg.filter((f) => f.kind === 'static').map(async (f) => {
    const [meta, srch] = await Promise.all([readJson(`idx/${f.id}/meta.json`), readJson(`idx/${f.id}/search.json`)]);
    if (meta) files[`idx/${f.id}/meta.json`] = meta; else if (prevFiles[`idx/${f.id}/meta.json`]) files[`idx/${f.id}/meta.json`] = prevFiles[`idx/${f.id}/meta.json`];
    if (srch) files[`idx/${f.id}/search.json`] = srch; else if (prevFiles[`idx/${f.id}/search.json`]) files[`idx/${f.id}/search.json`] = prevFiles[`idx/${f.id}/search.json`];
  }));
  const geoIndex = await readJson('geo/index.json') || prevFiles['geo/index.json'] || null;
  if (geoIndex) {
    files['geo/index.json'] = geoIndex;
    await Promise.all(Object.keys(geoIndex.countries || {}).map(async (cc) => {
      const k = cc === 'EU' ? 'geo/EU/colors.json' : `geo/${cc}/manifest.json`;
      const v = await readJson(k) || prevFiles[k];
      if (v) files[k] = v;
    }));
  }
  const bundle = JSON.stringify({ v: 1, at: Date.now(), files });
  const gz = await new Response(new Blob([bundle]).stream().pipeThrough(new CompressionStream('gzip'))).arrayBuffer();
  const o = { httpMetadata: { contentType: 'application/json', cacheControl: 'public, max-age=30' } };
  await env.BUCKET.put('pub/feeds.json', feeds, o); await env.BUCKET.put('pub/search.json', search, o);
  await env.BUCKET.put('pub/start.json', gz, { httpMetadata: { contentType: 'application/json', contentEncoding: 'gzip', cacheControl: 'public, max-age=30' } });
  await env.CFG.put('pub_sig', sig);
  return true;
}

// Consommation Cloudflare (taille R2, opérations classe A / B du mois) publiée dans pub/usage.json
// pour l'onglet Consommation de la page Sources. Identifiants : cfg/cf_usage (enregistrés depuis
// la page Sources) ou variables d'environnement CF_ACCOUNT_ID + CF_ANALYTICS_TOKEN (secrets GitHub).
export async function publishUsage(env) {
  const cfg = JSON.parse((await env.CFG.get('cf_usage')) || '{}');
  const account = cfg.account || env.CF_ACCOUNT_ID || '', token = cfg.token || env.CF_ANALYTICS_TOKEN || '';
  if (!account || !token) return false;
  const cached = JSON.parse((await env.CFG.get('usage_cache')) || 'null');
  if (cached && Date.now() - cached.at < 5 * 60e3) return false;
  const now = new Date(), d0 = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
  const m0 = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1)), st0 = new Date(now - 2 * 86400e3);
  const query = `query($a:String!,$m0:Time!,$t1:Time!,$s0:Time!){viewer{accounts(filter:{accountTag:$a}){
    ops:r2OperationsAdaptiveGroups(limit:10000,filter:{datetime_geq:$m0,datetime_leq:$t1}){sum{requests}dimensions{actionType bucketName}}
    st:r2StorageAdaptiveGroups(limit:1000,filter:{datetime_geq:$s0,datetime_leq:$t1},orderBy:[datetime_DESC]){max{payloadSize metadataSize objectCount}dimensions{bucketName datetime}}}}}`;
  const r = await fetch('https://api.cloudflare.com/client/v4/graphql', { method: 'POST',
    headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
    body: JSON.stringify({ query, variables: { a: account, m0: m0.toISOString(), t1: now.toISOString(), s0: st0.toISOString() } }) });
  const j = await r.json();
  if (j.errors?.length) throw new Error(j.errors.map((e) => e.message).join(' · '));
  const A = j.data?.viewer?.accounts?.[0] || {};
  const CLASS_A = new Set(['ListBuckets', 'PutBucket', 'ListObjects', 'ListObjectsV2', 'PutObject', 'CopyObject', 'CompleteMultipartUpload', 'CreateMultipartUpload', 'ListMultipartUploads', 'UploadPart', 'UploadPartCopy', 'ListParts', 'PutBucketEncryption', 'PutBucketCors', 'PutBucketLifecycleConfiguration']);
  const CLASS_B = new Set(['HeadBucket', 'HeadObject', 'GetObject', 'UsageSummary', 'GetBucketEncryption', 'GetBucketLocation', 'GetBucketCors', 'GetBucketLifecycleConfiguration']);
  const buckets = {}; let ca = 0, cb = 0;
  for (const x of A.ops || []) { const n = x.sum?.requests || 0, t = x.dimensions?.actionType, bk = x.dimensions?.bucketName || '?';
    buckets[bk] ||= { a: 0, b: 0, size: 0, objects: 0 };
    if (CLASS_A.has(t)) { ca += n; buckets[bk].a += n; } else if (CLASS_B.has(t)) { cb += n; buckets[bk].b += n; } }
  const seen = new Set(); let size = 0, objects = 0;
  for (const x of A.st || []) { const bk = x.dimensions?.bucketName; if (!bk || seen.has(bk)) continue; seen.add(bk);
    const sz = (x.max?.payloadSize || 0) + (x.max?.metadataSize || 0); size += sz; objects += x.max?.objectCount || 0;
    buckets[bk] ||= { a: 0, b: 0, size: 0, objects: 0 }; buckets[bk].size = sz; buckets[bk].objects = x.max?.objectCount || 0; }
  const out = { at: Date.now(),
    day: { from: d0.toISOString(), to: now.toISOString(), requests: 0 },
    month: { from: m0.toISOString(), to: now.toISOString(), requests: 0, classA: ca, classB: cb },
    r2: { size, objects }, buckets,
    limits: { requestsDay: 100000, classA: 1e6, classB: 1e7, size: 10e9 } };
  await env.CFG.put('usage_cache', JSON.stringify(out));
  await env.BUCKET.put('pub/usage.json', JSON.stringify(out), { httpMetadata: { contentType: 'application/json', cacheControl: 'public, max-age=60' } });
  return true;
}
