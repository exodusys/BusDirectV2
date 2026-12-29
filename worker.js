// Worker BusDirect : pont temps réel. Le téléphone demande /rt/<id>, un objet
// durable unique par flux va chercher le fichier chez le fournisseur (clé
// gardée côté serveur), le garde pendant l'intervalle Sources et le sert à
// tous les téléphones. Aucune écriture ni lecture R2 pour le temps réel.
import { routed } from './bucket.js';
import { withCfg, getConfig, getSettings } from './refresh.js';
import { withAuth } from './auth.js';

const CORS = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
  'Access-Control-Expose-Headers': 'Content-Length, X-BusDirect-At, X-BusDirect-Cache, X-BusDirect-Gap, X-BusDirect-Map' };

export class RtCache {
  constructor(state) { this.state = state; this.buf = null; this.at = 0; this.inflight = null; }
  async fetch(req) {
    const body = await req.json();
    /* v527 : configuration temps réel gardée dans l'objet durable (0 lecture R2
       par appel /rt après le premier chargement ; invalidée par Sources). */
    if (body.cfgGet) { const cfg = await this.state.storage.get('cfg');
      return new Response(JSON.stringify(cfg || null), { headers: { ...CORS, 'Content-Type': 'application/json' } }); }
    if (body.cfgPut) { await this.state.storage.put('cfg', body.cfgPut);
      return new Response('ok', { headers: CORS }); }
    if (body.cfgDrop) { await this.state.storage.delete('cfg');
      return new Response('ok', { headers: CORS }); }
    if (body.log) { const list = (await this.state.storage.get('log')) || [];
      list.unshift(body.log); await this.state.storage.put('log', list.slice(0, 100));
      return new Response('ok', { headers: CORS }); }
    if (body.getLog) { const list = (await this.state.storage.get('log')) || [];
      return new Response(JSON.stringify(list), { headers: { ...CORS, 'Content-Type': 'application/json' } }); }
    const { feed, gap, map } = body;
    if (this.buf && Date.now() - this.at < gap * 1000)
      return new Response(this.buf, { encodeBody: 'manual', headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'gzip', 'X-BusDirect-Cache': 'hit', 'X-BusDirect-At': String(this.at), 'X-BusDirect-Gap': String(gap), 'X-BusDirect-Map': map ? '1' : '0', 'Content-Length': String(this.buf.byteLength) } });
    if (!this.inflight) this.inflight = (async () => {
      const [u, h] = withAuth(feed);
      const r = await fetch(u, { headers: h });
      if (!r.ok) throw new Error('fournisseur HTTP ' + r.status);
      const raw = await r.arrayBuffer();
      const cs = new CompressionStream('gzip');
      this.buf = await new Response(new Blob([raw]).stream().pipeThrough(cs)).arrayBuffer();
      this.at = Date.now();
    })().finally(() => { this.inflight = null; });
    try { await this.inflight; } // les autres attendent le même relevé
    catch (err) { if (!this.buf) return new Response(err.message, { status: 502, headers: CORS }); }
    return new Response(this.buf, { encodeBody: 'manual', headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'gzip', 'X-BusDirect-Cache': 'miss', 'X-BusDirect-At': String(this.at), 'X-BusDirect-Gap': String(gap), 'X-BusDirect-Map': map ? '1' : '0', 'Content-Length': String(this.buf.byteLength) } });
  }
}

async function rtCfg(env, force) {
  const stub = env.RT_CACHE.get(env.RT_CACHE.idFromName('__cfg'));
  if (!force) { try { const j = await (await stub.fetch('https://rt-cache/', { method: 'POST', body: JSON.stringify({ cfgGet: 1 }) })).json();
    if (j && Array.isArray(j.rt)) return j; } catch (e) {} }
  const e = withCfg({ BUCKET: routed(env.BUCKET, env.PUBLIC) });
  const feeds = await getConfig(e), set = await getSettings(e);
  const cfg = { rt: feeds.filter((f) => f.kind === 'rt'),
    set: { rtGapAll: set.rtGapAll, showMapBtn: set.showMapBtn } };
  await stub.fetch('https://rt-cache/', { method: 'POST', body: JSON.stringify({ cfgPut: cfg }) }).catch(() => {});
  return cfg;
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.method === 'OPTIONS') return new Response(null, { headers: CORS });
    const logStub = env.RT_CACHE.get(env.RT_CACHE.idFromName('__log'));
    if (url.pathname === '/log') return logStub.fetch('https://rt-cache/', { method: 'POST', body: JSON.stringify({ getLog: 1 }) });
    if (url.pathname === '/cfg-drop' && req.method === 'POST') /* v527 : Sources a écrit feeds/settings */
      return env.RT_CACHE.get(env.RT_CACHE.idFromName('__cfg')).fetch('https://rt-cache/', { method: 'POST', body: JSON.stringify({ cfgDrop: 1 }) });
    const entry = { at: Date.now(), method: req.method, path: url.pathname,
      ua: (req.headers.get('user-agent') || '').slice(0, 120),
      country: req.cf?.country || '', city: req.cf?.city || '' };
    const m = url.pathname.match(/^\/rt\/(.+)$/);
    if (!m) await logStub.fetch('https://rt-cache/', { method: 'POST', body: JSON.stringify({ log: entry }) }).catch(() => {}); /* v527 : /rt non journalisé à chaque appel */
    if (!m) return new Response('BusDirect : pont temps réel, /rt/<id>.', { headers: CORS });
    const id = decodeURIComponent(m[1]);
    let cfg = await rtCfg(env);
    let feed = cfg.rt.find((f) => f.id === id);
    if (!feed) { cfg = await rtCfg(env, true); feed = cfg.rt.find((f) => f.id === id); } /* nouveau flux : une relecture */
    if (!feed) return new Response('flux inconnu', { status: 404, headers: CORS });
    const set = cfg.set || {}; const gap = +set.rtGapAll || +feed.rtGap || 120; /* v408 : réglage Carte joint à la réponse temps réel déjà demandée, aucun appel ajouté */
    const stub = env.RT_CACHE.get(env.RT_CACHE.idFromName(id));
    return stub.fetch('https://rt-cache/', { method: 'POST', body: JSON.stringify({ feed, gap, map: set.showMapBtn !== false }) });
  },
};
