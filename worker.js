// Worker BusDirect : pont temps réel. Le téléphone demande /rt/<id>, un objet
// durable unique par flux va chercher le fichier chez le fournisseur (clé
// gardée côté serveur), le garde pendant l'intervalle Sources et le sert à
// tous les téléphones. Aucune écriture ni lecture R2 pour le temps réel.
import { routed } from './bucket.js';
import { withCfg, getConfig, getSettings } from './refresh.js';
import { withAuth } from './auth.js';

const CORS = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
  'Access-Control-Expose-Headers': 'Content-Length, X-BusDirect-At, X-BusDirect-Cache, X-BusDirect-Gap' };

export class RtCache {
  constructor() { this.buf = null; this.at = 0; this.inflight = null; }
  async fetch(req) {
    const { feed, gap } = await req.json();
    if (this.buf && Date.now() - this.at < gap * 1000)
      return new Response(this.buf, { headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'X-BusDirect-Cache': 'hit', 'X-BusDirect-At': String(this.at), 'X-BusDirect-Gap': String(gap), 'Content-Length': String(this.buf.byteLength) } });
    if (!this.inflight) this.inflight = (async () => {
      const [u, h] = withAuth(feed);
      const r = await fetch(u, { headers: h });
      if (!r.ok) throw new Error('fournisseur HTTP ' + r.status);
      this.buf = await r.arrayBuffer(); this.at = Date.now();
    })().finally(() => { this.inflight = null; });
    try { await this.inflight; } // les autres attendent le même relevé
    catch (err) { if (!this.buf) return new Response(err.message, { status: 502, headers: CORS }); }
    return new Response(this.buf, { headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'X-BusDirect-Cache': 'miss', 'X-BusDirect-At': String(this.at), 'X-BusDirect-Gap': String(gap), 'Content-Length': String(this.buf.byteLength) } });
  }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.method === 'OPTIONS') return new Response(null, { headers: CORS });
    const m = url.pathname.match(/^\/rt\/(.+)$/);
    if (!m) return new Response('BusDirect : pont temps réel, /rt/<id>.', { headers: CORS });
    const id = decodeURIComponent(m[1]);
    const e = withCfg({ BUCKET: routed(env.BUCKET, env.PUBLIC) });
    const feed = (await getConfig(e)).find((f) => f.kind === 'rt' && f.id === id);
    if (!feed) return new Response('flux inconnu', { status: 404, headers: CORS });
    const gap = +(await getSettings(e)).rtGapAll || +feed.rtGap || 120;
    const stub = env.RT_CACHE.get(env.RT_CACHE.idFromName(id));
    return stub.fetch('https://rt-cache/', { method: 'POST', body: JSON.stringify({ feed, gap }) });
  },
};
