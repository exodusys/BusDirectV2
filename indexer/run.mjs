// Indexation des GTFS par GitHub Actions : traite toute la file d'attente (sans serveur intermédiaire).
import { withCfg, runBatch, emptyTrash, housekeeping, getConfig, cleanOrphans, getIdxMeta, setIdxMeta, deleteKeys } from '../refresh.js'; /* v384 */

// Mesure exacte et en direct de R2 : une liste complète au départ (pas de limite sur GitHub),
// puis chaque écriture / suppression met le total à jour ; publié toutes les 30 s pour sources.html (v384).
async function tracked(raw) {
  const sizes = new Map();
  let cursor;
  do { const l = await raw.list({ cursor, limit: 1000 }); for (const o of l.objects) sizes.set(o.key, o.size); cursor = l.truncated ? l.cursor : null; } while (cursor);
  const CACHE = 'cfg/storage_cache';
  let dirty = true, closed = false;
  const snapshot = () => {
    const by = { gtfs: 0, index: 0, geo: 0, rt: 0, config: 0, pub: 0, autre: 0 }, per = {}, perN = {}, detail = {}; let total = 0, count = 0; /* v437 : pub/ détaillé */
    for (const [k, sz] of sizes) {
      if (k === CACHE) continue;
      total += sz; count++;
      const id = k.startsWith('gtfs/') ? k.slice(5).replace(/\.zip$/, '') : k.startsWith('idx/') ? k.split('/')[1] : null;
      by[k.startsWith('gtfs/') ? 'gtfs' : k.startsWith('idx/') ? 'index' : k.startsWith('geo/') ? 'geo' : k.startsWith('rt/') ? 'rt' : k.startsWith('cfg/') ? 'config' : k.startsWith('pub/') ? 'pub' : 'autre'] += sz;
      const dk = k.startsWith('pub/region/') ? 'pub/region (groupés régions)' : k.startsWith('pub/country/') ? 'pub/country (groupés pays)' : k.startsWith('pub/') ? 'pub/ (listes, recherche arrêts)' : k.split('/')[0] + '/';
      if (dk.startsWith('pub/') || !['gtfs/','idx/','geo/','rt/','cfg/'].includes(dk)) { const d = detail[dk] ||= { b: 0, n: 0 }; d.b += sz; d.n++; }
      if (id) per[id] = (per[id] || 0) + sz;
      if (k.startsWith('idx/')) perN[id] = (perN[id] || 0) + 1;
    }
    const FREE = 10e9;
    return { total, count, by, detail, per, perN, free: FREE, available: Math.max(0, FREE - total), at: Date.now(), exact: true, live: !closed };
  };
  const flush = async () => { if (!dirty) return; dirty = false; try { await raw.put(CACHE, JSON.stringify(snapshot())); } catch (e) { dirty = true; } };
  const timer = setInterval(flush, 30000); /* v384 : mesure du stockage publiée toutes les 30 s (snapshot O(n) + écriture R2), finale à la fermeture */
  console.log(`R2 au départ : ${sizes.size} objets`);
  const B = {
    ...raw,
    async put(k, v, o) {
      const r = await raw.put(k, v, o);
      const sz = typeof v === 'string' ? Buffer.byteLength(v) : v?.byteLength ?? (await raw.head(k))?.size ?? 0;
      sizes.set(k, sz); dirty = true; return r;
    },
    async delete(keys) { await raw.delete(keys); for (const k of [].concat(keys)) sizes.delete(k); dirty = true; },
    async close() { clearInterval(timer); closed = true; dirty = true; await flush(); },
  };
  await flush();
  return B;
}

export async function main(rawBucket, maxMs = 5 * 3600e3) {
  const BUCKET = await tracked(rawBucket);
  try { return await run(BUCKET, maxMs); } finally { await BUCKET.close(); }
}

async function run(BUCKET, maxMs) {
  const env = withCfg({ BUCKET, INDEXER_RUN: 'github', _bdCache: 1 }); /* v384 : config/meta partagés */
  // Passage au compartiment public : les anciens index du compartiment privé sont effacés et tout est réindexé une fois
  if (BUCKET.pub && (await env.CFG.get('pub_migrated')) !== '1') {
    await Promise.all(['idx/', 'geo/', 'rt/'].map(async (pre) => { let cur; do { const l = await BUCKET.priv.list({ prefix: pre, cursor: cur, limit: 1000 }); if (l.objects.length) await BUCKET.priv.delete(l.objects.map((o) => o.key)); cur = l.truncated ? l.cursor : null; } while (cur); })); /* v384 */
    const st = JSON.parse((await env.CFG.get('status')) || '{}'); for (const id of Object.keys(st)) if (st[id]) { st[id].fmt = 0; st[id].search = null; }
    await env.CFG.put('status', JSON.stringify(st)); await env.CFG.put('pub_migrated', '1');
    console.log('Compartiment public activé : anciens index effacés, réindexation complète.');
  }
  await env.CFG.put('lock', '0'); // une seule exécution à la fois (groupe de concurrence GitHub)
  await housekeeping(env, console.log);
  // Pendant une longue indexation, les suppressions demandées depuis sources.html sont faites toutes les 30 s
  let busy = false;
  const hk = setInterval(async () => { if (busy) return; busy = true; try { await housekeeping(env, console.log); } catch (e) { console.warn('Ménage : ' + e.message); } finally { busy = false; } }, 30000);
  let res;
  try { res = await runBatch(env, { batch: 100000, maxMs, by: 'github', parallel: 2, forceAll: process.env.BD_FORCE === 'oui' }); /* v381 : 2 sources à la fois, forçage manuel possible */ }
  finally { clearInterval(hk); while (busy) await new Promise((r) => setTimeout(r, 500)); }
  await housekeeping(env, console.log); // suppressions demandées pendant l'exécution
  await cleanSpread(env).catch((e) => console.warn('Fin d’étalement : ' + e.message));
  await cleanOrphans(env, console.log).catch((e) => console.warn('Nettoyage R2 : ' + e.message));
  for (const r of res) console.log(`${r.id} : ${r.status}${r.stops != null ? ` (${r.stops} arrêts, ${r.trips} courses)` : ''}`);
  console.log(`${res.length} source(s) traitée(s).`);
  return res;
}

// Fin de l'étalement (exécution GitHub de chaque heure) : la version précédente du moteur n'est plus annoncée
// et ses fichiers sont supprimés dès que la période d'étalement est passée → une seule version sur R2.
async function cleanSpread(env) {
  const B = env.BUCKET, H = (v) => (v == null ? [] : typeof v === 'string' ? [v] : Object.values(v));
  const feeds = (await getConfig(env)).filter((x) => x.kind === 'static');
  let nx = 0; /* v384 : sources 8 à la fois, meta partagés (avant : une lecture meta en série par source) */
  await Promise.all([...Array(Math.min(8, feeds.length || 1))].map(async () => {
    while (nx < feeds.length) {
      const f = feeds[nx++];
      const m = await getIdxMeta(env, f.id); if (!m) continue;
      if (!m.rtPrev || !Object.keys(m.rtPrev).length) continue;
      if (Date.now() - (m.rtAt || 0) < Math.max(1, m.rts || 1) * 864e5) continue; // étalement pas encore terminé
      const F = (h) => String(h).split('@')[0], cur = new Set([...Object.values(m.rt || {}).flatMap(H), ...(m.rtBase ? [m.rtBase] : [])].map(F));
      const del = [...new Set(Object.values(m.rtPrev).flatMap(H).map(F))].filter((h) => !cur.has(h)).map((h) => `idx/${f.id}/o/${h}.json`);
      m.rtPrev = {}; if (m.rtPacks) for (const k of Object.keys(m.rtPacks)) if (!cur.has(k)) delete m.rtPacks[k];
      await B.put(`idx/${f.id}/meta.json`, JSON.stringify(m), { httpMetadata: { contentType: 'application/json', cacheControl: 'no-cache' } }); // d'abord plus annoncés…
      setIdxMeta(env, f.id, m);
      await deleteKeys(B, del); // …puis supprimés, lots en parallèle
      console.log(`${f.id} : fin de l’étalement, ${del.length} ancien(s) fichier(s) moteur supprimé(s)`);
    }
  }));
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { r2Buckets } = await import('./r2.mjs');
  main(await r2Buckets()).catch((e) => { console.error(e); process.exit(1); });
}
