// Temps réel via GitHub Actions (option Sources « Temps réel (GTFS-RT) » = GitHub) :
// boucle ~55 min, relève chaque flux à son intervalle, réunit TOUS les flux dans UN seul
// fichier multi-membres Brotli 11 rt/all.pb.br (un membre par flux, v415) + rt/index.json
// {at, feeds:{<id>:{country, offset, length, at}}} : le téléphone lit l'index puis
// télécharge par Range uniquement le membre de son pays. Si mode Worker : sortie immédiate.
import { brotliCompress, constants as ZC } from 'node:zlib'; /* v415 : Brotli 11 asynchrone */
const brA = (b) => new Promise((res, rej) => brotliCompress(b, { params: { [ZC.BROTLI_PARAM_QUALITY]: 11, [ZC.BROTLI_PARAM_LGWIN]: 24, [ZC.BROTLI_PARAM_SIZE_HINT]: b.length } }, (e, x) => (e ? rej(e) : res(x))));
import { r2Buckets } from './r2.mjs';
import { withCfg, getConfig, getSettings } from '../refresh.js';
import { withAuth } from '../auth.js';
const env = withCfg({ BUCKET: await r2Buckets(), _bdCache: 1 }); /* v384 */
const settings = await getSettings(env).catch(() => ({}));
if (settings.rtMode !== 'github') { console.log('Temps réel : mode Worker, rien à faire dans GitHub Actions.'); process.exit(0); }
let feeds = (await getConfig(env)).filter((f) => f.kind === 'rt' && f.url && !/gtfs-sa|alert/i.test(f.url));
const end = Date.now() + 55 * 60e3, next = new Map(), members = new Map();
async function publish() {
  if (!members.size) return;
  let offset = 0; const parts = [], index = { at: Date.now(), enc: 'br', feeds: {} }; /* v415 */
  for (const f of feeds) { const m = members.get(f.id); if (!m) continue;
    index.feeds[f.id] = { country: f.country || '', offset, length: m.br.length, at: m.at };
    parts.push(m.br); offset += m.br.length; }
  await env.BUCKET.put('rt/all.pb.br', Buffer.concat(parts), { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'no-cache' } });
  await env.BUCKET.put('rt/index.json', JSON.stringify(index), { httpMetadata: { contentType: 'application/json', cacheControl: 'no-cache' } });
  console.log(`rt/all.pb.br : ${offset} octets, ${parts.length} flux`);
}
let lastCfg = Date.now();
while (Date.now() < end) {
  if (Date.now() - lastCfg > 60e3) { lastCfg = Date.now(); // relire le réglage : bascule Worker = arrêt sous une minute, sans relever en double
    const s = await getSettings(env).catch(() => ({}));
    if (s.rtMode !== 'github') { console.log('Temps réel : mode repassé sur Worker, arrêt de la boucle GitHub.'); break; }
    feeds = (await getConfig(env)).filter((f) => f.kind === 'rt' && f.url && !/gtfs-sa|alert/i.test(f.url)); }
  let changed = false;
  /* v384 : flux dus relevés 8 à la fois avec délai de 20 s (avant : en série sans
     délai, un fournisseur figé bloquait tous les autres flux du relevé) */
  const due = feeds.filter((f) => Date.now() >= (next.get(f.id) || 0));
  let nx = 0;
  await Promise.all([...Array(Math.min(8, due.length || 1))].map(async () => {
    while (nx < due.length) {
      const f = due[nx++];
      next.set(f.id, Date.now() + Math.max(10, +f.rtGap || 120) * 1000);
      try { const [u, h] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-indexer' });
        const r = await fetch(u, { headers: h, signal: AbortSignal.timeout(20000) }); if (!r.ok) { console.error(f.id, 'HTTP', r.status); continue; }
        const buf = Buffer.from(await r.arrayBuffer());
        members.set(f.id, { br: await brA(buf), at: Date.now() }); changed = true;
        console.log(f.id, buf.length, 'octets');
      } catch (e) { console.error(f.id, e.message); }
    }
  }));
  if (changed) await publish();
  await new Promise((r) => setTimeout(r, 5000));
}
