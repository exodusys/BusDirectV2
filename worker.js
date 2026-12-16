// Worker BusDirect : pont temps réel. Le téléphone demande /rt/<id>, le Worker
// va chercher le flux chez le fournisseur (clé gardée côté serveur), le garde
// en cache pendant l'intervalle Sources, et le renvoie sans rien écrire sur R2.
import { routed } from './bucket.js';
import { withCfg, getConfig, getSettings } from './refresh.js';
import { withAuth } from './auth.js';

const MEM = new Map(); // cache mémoire de l'isolat, en plus du cache Cloudflare
const CORS = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS' };

export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    if (req.method === 'OPTIONS') return new Response(null, { headers: CORS });
    const m = url.pathname.match(/^\/rt\/(.+)$/);
    if (!m) return new Response('BusDirect : pont temps réel, /rt/<id>.', { headers: CORS });
    const id = decodeURIComponent(m[1]);
    const e = withCfg({ BUCKET: routed(env.BUCKET, env.PUBLIC) });
    const feed = (await getConfig(e)).find((f) => f.kind === 'rt' && f.id === id);
    if (!feed) return new Response('flux inconnu', { status: 404, headers: CORS });
    const gap = +(await getSettings(e)).rtGapAll || +feed.rtGap || 120;
    const cache = caches.default, key = new Request(url.origin + '/rt/' + id);
    const mem = MEM.get(id);
    if (mem && Date.now() - mem.at < gap * 1000) return new Response(mem.buf, { headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'X-BusDirect-Cache': 'memory', 'X-BusDirect-At': String(mem.at), 'Access-Control-Expose-Headers': 'Content-Length, X-BusDirect-At' } });
    const hit = await cache.match(key);
    if (hit) return new Response(hit.body, { headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'X-BusDirect-Cache': 'hit', 'Access-Control-Expose-Headers': 'Content-Length, X-BusDirect-At' } });
    // Un seul va chercher le flux chez le fournisseur, les autres attendent le cache
    const lock = new Request(url.origin + '/rt-lock/' + id);
    if (await cache.match(lock)) {
      for (let i = 0; i < 50; i++) { await new Promise((r) => setTimeout(r, 200));
        const again = await cache.match(key);
        if (again) return new Response(again.body, { headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'X-BusDirect-Cache': 'waited', 'Access-Control-Expose-Headers': 'Content-Length, X-BusDirect-At' } }); }
    }
    await cache.put(lock, new Response('1', { headers: { 'Cache-Control': 'public, max-age=15' } }));
    try {
      const [u, h] = withAuth(feed);
      const r = await fetch(u, { headers: h, cf: { cacheTtl: gap, cacheEverything: true } });
      if (!r.ok) throw new Error('fournisseur HTTP ' + r.status);
      const buf = await r.arrayBuffer(); MEM.set(id, { buf, at: Date.now() });
      const res = new Response(buf, { headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'Cache-Control': 'public, max-age=' + gap, 'X-BusDirect-At': String(Date.now()), 'Access-Control-Expose-Headers': 'Content-Length, X-BusDirect-At' } });
      await cache.put(key, res.clone()).catch(() => {}); ctx.waitUntil(cache.delete(lock));
      return res;
    } catch (err) { // secours : dernière copie R2 si elle existe encore
      const o = await e.BUCKET.get('rt/' + id + '.pb').catch(() => null);
      if (o) return new Response(o.body, { headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'X-BusDirect-Cache': 'r2' } });
      return new Response(err.message, { status: 502, headers: CORS });
    }
  },
};
