import { rtCached, isPolled, RT_FRESH_MS } from './rtpoll.js';
// API (format de réponse type MOTIS), calculée à partir des GTFS / GTFS-RT
// stockés sur Cloudflare. Index « fmt 3 » : chaque requête ne lit que quelques petits fichiers
//   meta.json (quelques Ko) · t/<dalle>.json (arrêts + départs d'une zone) · b/<n>.json (256 courses) · c/<mois>.json (calendrier en bits)
import { tileKey } from './gtfs.js';
import * as RTX from './rt.js'; // import souple : un ancien rt.js gardé en cache par Safari ne bloque plus tout le calcul
const decodeTripUpdates = RTX.decodeTripUpdates;
const indexTripUpdates = RTX.indexTripUpdates || ((buf) => { const all = RTX.decodeTripUpdates(buf), ks = Object.keys(all); return { size: ks.length, has: (id) => id in all, get: (id) => all[id] }; });
import { withAuth } from './auth.js';

const mem = { geoSh: new Map(), shapes: new Map(), infos: new Map(), cfg: null, cfgAt: 0, tiles: new Map(), buckets: new Map(), months: new Map(), rt: new Map(), nb: new Map() };
const lru = (m, k, v, max) => { m.delete(k); m.set(k, v); if (m.size > max) m.delete(m.keys().next().value); return v; };

// ---------- Fuseaux horaires ----------
const fmts = new Map();
function tzOff(tz, ms) {
  let f = fmts.get(tz);
  if (!f) fmts.set(tz, (f = new Intl.DateTimeFormat('en-US', { timeZone: tz, hourCycle: 'h23', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit' })));
  const p = Object.fromEntries(f.formatToParts(new Date(ms)).map((x) => [x.type, x.value]));
  return Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour, +p.minute, +p.second) - Math.floor(ms / 1000) * 1000;
}
const ymdParts = (n) => [Math.floor(n / 10000), Math.floor(n / 100) % 100, n % 100];
function dayBase(tz, ymd) { const [y, m, d] = ymdParts(ymd); const noon = Date.UTC(y, m - 1, d, 12); return noon - tzOff(tz, noon) - 12 * 3600e3; }
function localYmd(tz, ms) { const d = new Date(ms + tzOff(tz, ms)); return d.getUTCFullYear() * 10000 + (d.getUTCMonth() + 1) * 100 + d.getUTCDate(); }
function addDays(ymd, n) { const [y, m, d] = ymdParts(ymd); const t = new Date(Date.UTC(y, m - 1, d + n)); return t.getUTCFullYear() * 10000 + (t.getUTCMonth() + 1) * 100 + t.getUTCDate(); }

// ---------- Chargement à la demande ----------
// Liste des sources et fichiers meta : la version en mémoire sert tout de suite, la mise à jour se fait en arrière-plan
let cfgP = null;
async function config(env) {
  const load = () => (cfgP ||= env.CFG.get('feeds').then((t) => { mem.cfg = JSON.parse(t || '[]'); mem.cfgAt = Date.now(); return mem.cfg; }).finally(() => (cfgP = null)));
  if (mem.cfg) { if (Date.now() - mem.cfgAt > 30e3) load().catch(() => {}); return mem.cfg; }
  return load();
}
const infoP = new Map();
async function info(env, id) {
  const c = mem.infos.get(id);
  const load = () => { let p = infoP.get(id); if (!p) { p = (async () => {
    const o = await env.BUCKET.get(`idx/${id}/meta.json`);
    let I = null;
    if (o) { I = await o.json(); if (![3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15].includes(I.fmt)) I = null; else { I.id = id; I.tileSet = new Set(I.tiles); } }
    mem.infos.set(id, { at: Date.now(), I }); return I;
  })().finally(() => infoP.delete(id)); infoP.set(id, p); } return p; };
  if (c) { if (Date.now() - c.at > 30e3) load().catch(() => {}); return c.I; }
  return load();
}
/* v391 : sources hors liste du téléphone mais explicitement demandées par un arrêt
   choisi dans la recherche toutes sources (ex. Munich dans fr-83582 alors que seuls
   les parcours suisses sont sauvegardés). Leur meta est lu directement et elles
   rejoignent infos() pour le calcul, moteur destination compris. Sans ça :
   dests:0, « arrivée:aucune source », aucun départ (capture Chris 2026-12-23). */
const EXTRA_FEEDS = new Set();
async function ensureFeed(env, id) { if (!id) return null; const I = await info(env, id).catch(() => null); if (I) EXTRA_FEEDS.add(id); return I; }
async function infos(env) { const ids = [...new Set([...(await config(env)).filter((f) => f.kind === 'static').map((f) => f.id), ...EXTRA_FEEDS])];
  return (await Promise.all(ids.map((id) => info(env, id)))).filter(Boolean); }
// Emplacement d'un fichier d'index : par empreinte de contenu (format 5) ou par dossier de version (formats 3-4)
const fkey = (I, kind, name) => (I.h ? (I.h[kind]?.[name] ? `idx/${I.id}/o/${I.h[kind][name]}.json` : null) : `idx/${I.id}/${I.v}/${kind}/${name}.json`);
// Fichiers gardés en mémoire dans le téléphone ; une seule requête par fichier même si plusieurs calculs le demandent
const BIG = typeof window !== 'undefined' ? 0.6 : 1, inflight = new Map();
// Dalles : mémoire limitée par la taille réelle des fichiers (une dalle de centre-ville peut peser plusieurs Mo)
const TILE_BUDGET = typeof window !== 'undefined' ? 20e6 : 400e6, tileW = new Map(); let tileTotal = 0;
// Fichiers d'index compressés (format 7) : le navigateur les décompresse d'habitude tout seul ; sinon on le fait ici
async function bytesOf(o) {
  let u = new Uint8Array(await o.arrayBuffer());
  if (u[0] === 0x1f && u[1] === 0x8b) u = new Uint8Array(await new Response(new Blob([u]).stream().pipeThrough(new DecompressionStream('gzip'))).arrayBuffer());
  else if (o && o.httpMetadata && o.httpMetadata.contentEncoding === 'br') { try { u = new Uint8Array(await new Response(new Blob([u]).stream().pipeThrough(new DecompressionStream('brotli'))).arrayBuffer()); } catch {} } // lecture directe dans R2 d'un moteur en Brotli
  return u;
}
const textOf = async (o) => new TextDecoder().decode(await bytesOf(o));
async function getJson(env, key, cache, max) {
  if (!key) return null;
  if (cache.has(key)) { const v = cache.get(key); cache.delete(key); cache.set(key, v); return v; }
  let p = inflight.get(key);
  if (!p) { p = env.BUCKET.get(key).then(async (o) => { if (!o) return [null, 0]; if (!o.arrayBuffer) { const v = await o.json(); return [v, 1e5]; } const t = await textOf(o); return [JSON.parse(t), t.length]; }).finally(() => inflight.delete(key)); inflight.set(key, p); }
  const [v, w] = await p;
  cache.set(key, v);
  if (cache === mem.tiles) {
    tileW.set(key, w); tileTotal += w;
    while ((tileTotal > TILE_BUDGET || cache.size > 400) && cache.size > 3) { const old = cache.keys().next().value; tileTotal -= tileW.get(old) || 0; tileW.delete(old); cache.delete(old); }
  } else while (cache.size > max * BIG) cache.delete(cache.keys().next().value);
  return v;
}
// Arrêts d'une zone : pris dans le moteur quand il est chargé (plus de fichier « arrêts par zone » à télécharger)
const tile = (env, I, k) => { const E = ENG.get(I.id); if (E && E.X) { if (!E.byTile) { E.byTile = new Map(); E.X.s.forEach((s, g) => { let T = E.byTile.get(s[5]); if (!T) E.byTile.set(s[5], (T = { s: {}, r: E.X.r, h: E.X.h })); T.s[g] = s; }); } return Promise.resolve(E.byTile.get(k) || null); } // toujours une promesse (appels avec .catch)
  return I.tileSet.has(k) ? getJson(env, fkey(I, 't', k), mem.tiles, 80) : Promise.resolve(null); };
async function trip(env, I, ti) {
  { const E = engineTrip(ENG.get(I.id), ti); if (E) return E; } // moteur autonome : aucun fichier de courses
  for (const D of ENGDAYS.get(I.id) || []) { if (D === ENG.get(I.id)) continue; const E = engineTrip(D, ti); if (E) return E; } // téléphone : moteur réduit à un autre jour (trajet qui passe minuit)
  const b = Math.floor(ti / I.bs), B = await getJson(env, fkey(I, 'b', b), mem.buckets, 60);
  return B ? { tr: B.t[ti - b * I.bs], B } : null;
}
// Calendrier : bits des services actifs pour un jour
const unb64 = (s) => { const bin = atob(s), u = new Uint8Array(bin.length); for (let i = 0; i < bin.length; i++) u[i] = bin.charCodeAt(i); return u; };
async function dayBits(env, I, ymd) {
  const ym = String(ymd).slice(0, 6);
  if (!I.months.includes(ym)) return null;
  const m = await getJson(env, fkey(I, 'c', ym), mem.months, 24);
  const dd = String(ymd).slice(6), v = m && m[dd];
  if (!v) return null;
  if (typeof v === 'string') m[dd] = unb64(v);
  return m[dd];
}
const on = (bits, si) => !!bits && !!(bits[si >> 3] & (1 << (si & 7)));

// ---------- Temps réel ----------
// Temps réel : jamais bloquant plus de 2,5 s ; données récentes réutilisées (flux mis à jour toutes les 30 s),
// rafraîchies en arrière-plan pendant que l'horaire s'affiche
const rtInflight = new Map();
const RT_WORKER = 'https://busdirectv2.zdhmch4gnb-2ab.workers.dev';
async function rtBridge(id) { try { const r = await fetch(RT_WORKER + '/rt/' + encodeURIComponent(id), { cache: 'no-store' });
  if (!r.ok) return null; const g = +(r.headers.get('x-busdirect-gap') || 0);
  try { const mp = r.headers.get('x-busdirect-map'); if (mp === '0' || mp === '1') { localStorage.setItem('bd_show_map_btn', mp); localStorage.setItem('bd_show_map_at', String(Date.now())); } } catch {} /* v408 : réglage Carte dans la réponse temps réel déjà demandée, zéro appel R2 ajouté */ if (g) mem.rtGap = g * 1000; let buf = new Uint8Array(await r.arrayBuffer()); if (buf[0] === 0x1f && buf[1] === 0x8b) buf = new Uint8Array(await new Response(new Blob([buf]).stream().pipeThrough(new DecompressionStream('gzip'))).arrayBuffer());
  return { obj: { arrayBuffer: async () => buf.buffer }, at: Date.now() }; } catch { return null; } }

let rtIndexP = null;
async function rtGrouped(id, retry = false) { try { // v415 : un seul fichier multi-membres Brotli 11 (rt/all.pb.br, ancien gzip rt/all.pb.gz lu en repli) : index puis Range du seul flux du pays
  if (retry) rtIndexP = null; // index relu : le fichier a pu être réécrit entre l'index et le Range (positions décalées)
  rtIndexP ||= fetch('https://pub-a30426a765f644d5abe4071160287a10.r2.dev/rt/index.json', { cache: 'no-store' }).then((r) => r.ok ? r.json() : null).catch(() => null).finally(() => setTimeout(() => { rtIndexP = null; }, 30000));
  const ix = await rtIndexP, e = ix?.feeds?.[id]; if (!e) return null;
  const r = await fetch('https://pub-a30426a765f644d5abe4071160287a10.r2.dev/' + (ix.enc === 'br' ? 'rt/all.pb.br' : 'rt/all.pb.gz'), { cache: 'no-store', headers: { Range: `bytes=${e.offset}-${e.offset + e.length - 1}` } });
  if (!r.ok && r.status !== 206) return retry ? null : rtGrouped(id, true);
  let buf = new Uint8Array(await r.arrayBuffer());
  if (r.status === 200 && buf.length > e.length) buf = buf.subarray(e.offset, e.offset + e.length); // Range ignoré : on découpe localement
  if (buf.length !== e.length) return retry ? null : rtGrouped(id, true); // morceau incohérent : index périmé
  if (buf[0] === 0x1f && buf[1] === 0x8b) buf = new Uint8Array(await new Response(new Blob([buf]).stream().pipeThrough(new DecompressionStream('gzip'))).arrayBuffer()); /* ancien membre gzip */
  else buf = await unbr(buf, 'br'); /* v415 : membre Brotli 11 */
  return { obj: { arrayBuffer: async () => buf.buffer }, at: e.at || Date.now() }; } catch { return retry ? null : rtGrouped(id, true); } }
async function realtime(env, cc, waitMs = 600) { /* v526 : waitMs long pour /trip (carte) : attendre le flux en cours au lieu de rendre l'horaire prévu après 600 ms, ce qui faisait disparaître le temps réel et sauter le véhicule à chaque libération mémoire de 3 s */
  if (typeof document !== 'undefined' && document.hidden) return mem.rt.get(cc || '')?.data || {}; // app en arrière-plan : aucun appel
  const key = cc || '', c = mem.rt.get(key), age = c ? Date.now() - c.at : Infinity;
  const gap = mem.rtGap || 600e3; // intervalle « Temps réel (GTFS-RT) » de Sources, appris à la première lecture
  if (age < gap) return c.data; // lu au démarrage, puis relu seulement après l'intervalle Sources
  let p = rtInflight.get(key);
  if (!p) { p = realtimeLoad(env, cc).finally(() => rtInflight.delete(key)); rtInflight.set(key, p); }
  if (c) return c.data; // ancienne copie tout de suite, la nouvelle arrive pour la prochaine liste
  return Promise.race([p, new Promise((r) => setTimeout(() => r({ _pending: true }), waitMs))]); // premier lancement : la liste s'affiche sans attendre le temps réel, qui s'ajoute dès décodé (bd-rt-ready) ; _pending distingue « pas encore lu » de « lu, course absente »
}
/* v497 : temps réel démarré dès l'ouverture du parcours, en parallèle du
   chargement du moteur et du calcul (avant : seulement à la construction de la
   première étape, après le calcul, puis recalcul complet de la liste à
   l'arrivée du flux — vidéo 26.12 20 h 57, « à l'heure » ~3 s après la liste
   horaire prévu). Pays = celui de la plus petite source statique couvrant le
   point (Genève : CH, pas FR/EU dont les zones couvrent aussi Genève sur le
   papier) ; aucun appel si l'index gardé est encore dans l'intervalle
   Sources, aucun appel en arrière-plan (realtime() le vérifie). */
async function rtStart(env, pts) {
  try {
    if (typeof document !== 'undefined' && document.hidden) return;
    const P = (pts || []).filter((x) => x && isFinite(x.lat) && isFinite(x.lon)); if (!P.length) return;
    const [cfg, all] = await Promise.all([config(env), infos(env)]);
    const rtCc = new Set(cfg.filter((f) => f.kind === 'rt').map((f) => f.country).filter(Boolean));
    const area = (I) => (I.bbox ? (I.bbox[2] - I.bbox[0]) * (I.bbox[3] - I.bbox[1]) : 1e9);
    const ccs = new Set();
    for (const pt of P) {
      const cand = all.filter((I) => I.country && rtCc.has(I.country) && inBox(I, pt, 0.05)).sort((a, b) => area(a) - area(b));
      if (cand.length) ccs.add(cand[0].country);
    }
    for (const cc of ccs) realtime(env, cc).catch(() => {});
  } catch {}
}
async function realtimeLoad(env, cc) {
  const feeds = (await config(env)).filter((f) => f.kind === 'rt' && (!cc || !f.country || f.country === cc) && !/gtfs-sa|alert/i.test(f.url)).slice(0, 6);
  if (feeds.length) mem.rtGap = Math.min(...feeds.map((f) => (+f.rtGap || 600) * 1000));
  if (typeof window !== 'undefined') { // téléphone : seulement les retards des courses affichées (décodées à la demande, pas tout le pays)
    const IX = [];
    // un seul fichier par flux du pays des parcours : rt/<id>.pb en direct sur R2
    await Promise.all(feeds.map(async (f) => { try { const polled = await isPolled(env, await config(env), f.id), maxAge = polled ? Infinity : RT_FRESH_MS // tolérance indéfinie : la dernière copie connue s'affiche toujours;
      const c = f.rtMode === 'github' ? await rtGrouped(f.id) : await rtBridge(f.id); // GitHub : Range dans rt/all.pb.br ; Worker : pont sans R2
      if (c) { if (window.bdCrumb) window.bdCrumb('temps réel : index ' + f.id); IX.push(indexTripUpdates(new Uint8Array(await c.obj.arrayBuffer()))); if (window.bdLog) window.bdLog('temps réel : ' + IX.at(-1).size + ' courses indexées'); } } catch (e) { if (window.bdLog) window.bdLog('temps réel : erreur ' + e.message); } }));
    const all = new Proxy({}, { get: (t, k) => { if (typeof k !== 'string' || k === '_byKey') return undefined; for (const x of IX) { const v = x.get(k); if (v) return v; } return undefined; },
      has: (t, k) => IX.some((x) => x.has(k)), ownKeys: () => [], getOwnPropertyDescriptor: () => undefined });
    if (!IX.length) Object.defineProperty(all, '_failed', { value: true }); /* v526 : aucun flux lu (échec réseau) ≠ course absente du flux */
    if (IX.length) mem.rt.set(cc || '', { at: Date.now(), data: all });
    if (IX.length) try { window.dispatchEvent(new CustomEvent('bd-rt-ready')); } catch {} /* v497 : pas d'événement si aucun flux lu */
    return all;
  }
  const all = {};
  await Promise.all(feeds.map(async (f) => {
    try {
      // Copie R2 tenue à jour toutes les 30 s par le cron ; appel direct seulement en secours
      const polled = await isPolled(env, await config(env), f.id);
      const c = await rtBridge(f.id);
      if (c) { if (typeof window !== 'undefined' && window.bdCrumb) window.bdCrumb('temps réel : ' + f.id); Object.assign(all, decodeTripUpdates(new Uint8Array(await c.obj.arrayBuffer()))); return; }
      if (polled) return; // jamais d'appel direct pour un flux suivi par le cron (quota du fournisseur)
      const [u, h] = withAuth(f);
      const r = await fetch(u, { headers: h, cf: { cacheTtl: 20, cacheEverything: true } });
      if (r.ok) Object.assign(all, decodeTripUpdates(new Uint8Array(await r.arrayBuffer())));
    } catch {}
  }));
  // Index de secours : arrêt + heure prévue → course temps réel (si les identifiants de courses diffèrent entre l'horaire et le flux)
  const byKey = new Map();
  for (const u of Object.values(all)) for (const x of (u.stu || []).slice(0, 2)) { // 2 arrêts par course suffisent (mémoire du téléphone)
    const e = x.dep || x.arr; if (!e || !e.time || !x.stopId) continue;
    const sched = e.time - (e.delay || 0); byKey.set(stopKey(x.stopId) + '@' + sched, u);
  }
  Object.defineProperty(all, '_byKey', { value: byKey, enumerable: false });
  mem.rt.set(cc || '', { at: Date.now(), data: all });
  return all;
}
// Identifiant d'arrêt sans quai : « 8587387:0:A » → « 8587387 », « ch:1:sloid:7387:1 » → « ch:1:sloid:7387 »
const h32 = (s) => { let h = 2166136261; s = String(s); for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619); return h >>> 0; };
const stopKey = (id) => { id = String(id || ''); return id[0] === '#' ? id : '#' + h32(stopBase(id)); }; // arrêt sans quai → numéro (identique à celui du moteur v4)
const stopBase = (id) => { id = String(id || ''); const m = /^(\d{7})/.exec(id); if (m) return m[1]; const s = /^(ch:1:sloid:\d+)/.exec(id); return s ? s[1] : id; };
function rtFor(rt, tr, st, base, B) {
  const u = rt[tr[0]]; if (u) return u;
  const K = rt._byKey; if (!K || !K.size) return null;
  for (let j = 0; j < st.length; j++) { // n’importe quel arrêt de la course : arrêt + heure prévue
    const s0 = B.s[st[j][0]]; if (!s0) continue;
    const hit = K.get(stopKey(s0[0]) + '@' + Math.round(base / 1000 + st[j][2])) || K.get(stopKey(s0[0]) + '@' + Math.round(base / 1000 + st[j][1]));
    if (hit) return hit;
  }
  return null;
}
function applyRt(u, st, base, B) {
  const out = st.map((s) => ({ a: base + s[1] * 1000, d: base + s[2] * 1000, cancelled: false }));
  if (!u) return { stops: out, rt: false };
  if (u.cancelled) { out.forEach((x) => (x.cancelled = true)); return { stops: out, rt: true }; }
  let delay = u.delay != null ? u.delay * 1000 : null;
  const ev = (e, sched) => (e ? (e.time ? e.time * 1000 - sched : e.delay != null ? e.delay * 1000 : null) : null);
  st.forEach((s, i) => {
    const raw = B.s[s[0]]?.[0];
    const rb = stopKey(raw), x = u.stu.find((z) => z.stopId && stopKey(z.stopId) === rb) || u.stu.find((z) => !z.stopId && z.seq === s[3]); // arrêt d'abord (numéros d'ordre parfois différents)
    if (x) {
      if (x.rel === 1) out[i].cancelled = true;
      const da = ev(x.arr, out[i].a), dd = ev(x.dep, out[i].d);
      if (da != null || dd != null) delay = dd ?? da;
      out[i].a += da ?? delay ?? 0; out[i].d += dd ?? da ?? delay ?? 0;
    } else if (delay != null) { out[i].a += delay; out[i].d += delay; }
  });
  return { stops: out, rt: true };
}

// ---------- Objets MOTIS ----------
const iso = (ms) => new Date(ms).toISOString();
function modeOf(t) {
  if (t === 0 || (t >= 900 && t < 1000)) return 'TRAM';
  if (t === 1 || (t >= 400 && t < 500)) return 'SUBWAY';
  if (t === 2 || (t >= 100 && t < 200)) return t === 101 || t === 102 ? 'LONG_DISTANCE' : t === 109 ? 'SUBURBAN' : 'REGIONAL_RAIL';
  if (t === 4 || (t >= 1000 && t < 1100) || t === 1200) return 'FERRY';
  if (t === 7 || t === 1400) return 'FUNICULAR';
  if (t === 5 || t === 6 || (t >= 1300 && t < 1400)) return 'AERIAL_LIFT';
  return 'BUS';
}
// Identifiant d'arrêt : flux|numéro|dalle (permet de retrouver l'arrêt en lisant une seule dalle)
const sid = (I, g, k) => `${I.id}|${g}|${k}`;
function place(I, s, g, k, x, sched) {
  return { name: s[1], stopId: sid(I, g, k), lat: s[2], lon: s[3], track: s[4] || undefined, scheduledTrack: s[4] || undefined,
    arrival: iso(x.a), departure: iso(x.d), scheduledArrival: iso(sched.a), scheduledDeparture: iso(sched.d), cancelled: x.cancelled || undefined };
}
function encPoly(coords, prec = 6) {
  const f = 10 ** prec; let out = '', pl = 0, pn = 0;
  const enc = (v) => { v = v < 0 ? ~(v << 1) : v << 1; let s = ''; while (v >= 0x20) { s += String.fromCharCode((0x20 | (v & 0x1f)) + 63); v >>= 5; } return s + String.fromCharCode(v + 63); };
  for (const [lon, lat] of coords) { const a = Math.round(lat * f), b = Math.round(lon * f); out += enc(a - pl) + enc(b - pn); pl = a; pn = b; }
  return out;
}
function decPoly(str, prec = 6) { const f = 10 ** prec; let i = 0, la = 0, lo = 0; const out = [];
  const dec = () => { let r = 0, sh = 0, b; do { b = str.charCodeAt(i++) - 63; r |= (b & 0x1f) << sh; sh += 5; } while (b >= 0x20); return r & 1 ? ~(r >> 1) : r >> 1; };
  while (i < str.length) { la += dec(); lo += dec(); out.push([lo / f, la / f]); } return out; }

/* v475 (17 Terrassière/Rive 25.12 00 h 45) : coupe finale exacte du tracé à l'arrêt de
   montée et à l'arrêt de descente. Un tronçon stocké peut dépasser l'arrêt (snap OSRM sur
   la chaussée suivante, ancien tracé entier pfaedle, géométrie gardée après trimEnds) tout
   en restant sous le seuil de détour de sanitizeSeg : il était dessiné jusqu'à l'arrêt
   suivant (Rive). On projette chaque arrêt dans l'ordre du parcours ; la descente est
   coupée au PREMIER passage près de l'arrêt après l'arrêt intermédiaire précédent, jamais
   au passage le plus proche plus loin. Même coupe pour pfaedle, OSM et GTFS. */
function clipExact(c, pts) {
  if (!c || c.length < 2 || !pts || pts.length < 2) return c;
  const kx = Math.cos(pts[0][1] * Math.PI / 180), dm = (p, q) => Math.hypot((p[0] - q[0]) * kx, p[1] - q[1]) * 111320;
  const projSeg = (i, p) => { const A = c[i], B = c[i + 1], vx = (B[0] - A[0]) * kx, vy = B[1] - A[1], L = vx * vx + vy * vy;
    const t = L ? Math.max(0, Math.min(1, (((p[0] - A[0]) * kx) * vx + (p[1] - A[1]) * vy) / L)) : 0;
    const q = [A[0] + (B[0] - A[0]) * t, A[1] + (B[1] - A[1]) * t]; return { i, q, d: dm(p, q) }; };
  const bestIn = (p, lo, hi) => { let best = null; for (let i = lo; i <= hi; i++) { const r = projSeg(i, p); if (!best || r.d < best.d) best = r; } return best; };
  const firstNear = (p, lo, hi) => { const best = bestIn(p, lo, hi); if (!best) return null;
    const tol = Math.max(30, best.d + 15);
    for (let i = lo; i <= hi; i++) { const r = projSeg(i, p); if (r.d <= tol) return r; } return best; };
  const last = c.length - 2;
  /* ancres intermédiaires dans l'ordre, puis montée avant la 1re ancre, descente après la dernière */
  const anchors = []; let from = 0;
  for (let j = 1; j + 1 < pts.length; j++) { const r = bestIn(pts[j], from, last); if (!r) return c; anchors.push(r); from = r.i; }
  const hi0 = anchors.length ? anchors[0].i : last;
  const r0 = bestIn(pts[0], 0, hi0);
  const lo1 = anchors.length ? anchors.at(-1).i : (r0 ? r0.i : 0);
  const r1 = firstNear(pts.at(-1), lo1, last);
  if (!r0 || !r1 || r1.i < r0.i || r0.d > 400 || r1.d > 400) return c;
  if (r1.i === r0.i && dm(r0.q, r1.q) < 1) return c;
  const out = [r0.q, ...c.slice(r0.i + 1, r1.i + 1), r1.q].filter((p, i, a) => !i || dm(p, a[i - 1]) > 0.5);
  return out.length > 1 ? out : c;
}
/* v432 : montée/descente déplacée vers un arrêt intermédiaire (trimEnds/cutLoops) : découper le tracé
   réel déjà calculé au lieu de le remplacer par les arrêts en ligne droite (ligne 41 avant Les Quibières
   et parcours principal droits le 24.12, alors que legshape/trip donnaient le tracé réel). */
function sliceGeom(leg, stops) {
  const straight = { points: encPoly(stops.map((x) => [x.lon, x.lat])), precision: 6 };
  try { const g = leg.legGeometry; if (!g || !g.points || stops.length < 2) return straight;
    const c = decPoly(g.points, g.precision || 6);
    if (c.length <= stops.length) return straight; /* déjà droit : rien à découper */
    const out = clipExact(c, stops.map((st) => [st.lon, st.lat])); /* v475 : coupe exacte montée/descente, premier passage à la descente */
    return out.length > 1 ? { points: encPoly(out), precision: 6 } : straight;
  } catch { return straight; } }
// Tracé réel (shapes.txt) entre deux arrêts ; null si absent (on relie alors les arrêts en ligne droite)
function decPoly5(str, a0) {
  const out = []; let i = 0, la = a0 ? Math.round(a0[1] * 1e5) : 0, lo = a0 ? Math.round(a0[0] * 1e5) : 0;
  const dec = () => { let r = 0, sh = 0, b; do { b = str.charCodeAt(i++) - 63; r |= (b & 0x1f) << sh; sh += 5; } while (b >= 0x20); return r & 1 ? ~(r >> 1) : r >> 1; };
  while (i < str.length) { la += dec(); lo += dec(); out.push([lo / 1e5, la / 1e5]); }
  return out;
}
async function shapeSlice(env, I, sh, A, Bs, mids) {
  if (sh == null || sh < 0 || !I.shapes) return null;
  const k = fkey(I, 'sh', sh >> 6); if (!k) return null;
  let pack = mem.shapes.get(k);
  if (!pack) { const o = await env.BUCKET.get(k); if (!o) return null; pack = JSON.parse(await textOf(o)); lru(mem.shapes, k, pack, 40); }
  const enc = pack[sh]; if (!enc) return null;
  const c = decPoly5(enc);
  const near = (s, from) => { let bi = from, bd = Infinity; for (let i = from; i < c.length; i++) { const d = (c[i][0] - s[3]) ** 2 + (c[i][1] - s[2]) ** 2; if (d < bd) { bd = d; bi = i; } } return [bi, bd]; };
  // On avance le long du tracé arrêt par arrêt (un tracé peut repasser par le même endroit)
  const TOL = 9e-6; // ≈ 300 m (gares : l'arrêt peut être loin de la voie)
  let [a, da] = near(A, 0), p = a;
  for (const m of mids) { const [q, dq] = near(m, p); if (dq < TOL) p = q; }
  let [b, db] = near(Bs, p);
  if (b <= a) [b, db] = near(Bs, a); // tracé qui repasse au même endroit
  if (b <= a || da > TOL || db > TOL) return null; // arrêt trop loin du tracé : tracé douteux
  return clipExact(c, [[A[3], A[2]], ...mids.map((m) => [m[3], m[2]]), [Bs[3], Bs[2]]]); /* v475 */
}
// Tracés « Adresses & lieux » (OSRM) : un par tronçon arrêt → arrêt suivant, mêmes clés que indexer/osrm.mjs
const segKind = (t) => (t === 3 || t === 11 || (t >= 200 && t < 300) || (t >= 700 && t < 900) ? 'C' : t === 0 || t === 1 || t === 2 || t === 5 || t === 6 || t === 7 || t === 12 || (t >= 100 && t < 200) || (t >= 400 && t < 500) || (t >= 900 && t < 1000) || (t >= 1300 && t < 1400) || t === 1400 ? 'R' /* v479 : téléphérique inclus */ : null);
const fnv = (s) => { let h = 0x811c9dc5; for (let i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 0x01000193); } return h >>> 0; };
// Tronçon d'un arrêt à l'autre : retire les détours au départ et à l'arrivée (arrêt accroché à la mauvaise chaussée → boucle ou demi-tour) :
// on repart du dernier passage près de l'arrêt de départ et on s'arrête au premier passage près de l'arrêt d'arrivée.
function trimSeg(c, a, b) {
  if (c.length < 2) return c;
  const kx = Math.cos(a[1] * Math.PI / 180), X = (p) => [p[0] * kx * 111320, p[1] * 111320], d = (p, q) => Math.hypot((p[0] - q[0]) * kx, p[1] - q[1]) * 111320, R = 30, MAX = 2000;
  // projection d'un point sur le segment [p,q] : distance et point projeté
  const proj = (p, q, s) => { const P = X(p), Q = X(q), S = X(s), vx = Q[0] - P[0], vy = Q[1] - P[1], L = vx * vx + vy * vy;
    let t = L ? ((S[0] - P[0]) * vx + (S[1] - P[1]) * vy) / L : 0; t = t < 0 ? 0 : t > 1 ? 1 : t;
    return { d: Math.hypot(P[0] + t * vx - S[0], P[1] + t * vy - S[1]), pt: [p[0] + t * (q[0] - p[0]), p[1] + t * (q[1] - p[1])] }; };
  // départ : dernier passage près de l'arrêt de départ (dans les 2 premiers km)
  // (dans le dernier passage, on prend le point le plus proche de l'arrêt, pas la fin du passage)
  let s0 = -1, p0 = null, run = 0, bd = Infinity, inRun = false;
  for (let i = 0; i + 1 < c.length; i++) { const r = proj(c[i], c[i + 1], a);
    if (r.d < R) { if (!inRun) { bd = Infinity; inRun = true; } if (r.d < bd) { bd = r.d; s0 = i; p0 = r.pt; } } else inRun = false;
    run += d(c[i], c[i + 1]); if (run > MAX) break; }
  // arrivée : premier passage près de l'arrêt d'arrivée (dans les 2 derniers km), après le départ
  let s1 = -1, p1 = null; run = 0; bd = Infinity; inRun = false;
  for (let i = c.length - 2; i >= Math.max(0, s0); i--) { const r = proj(c[i], c[i + 1], b);
    if (r.d < R && !(i === s0 && p0 && d(c[i], r.pt) < d(c[i], p0))) { if (!inRun) { bd = Infinity; inRun = true; } if (r.d < bd) { bd = r.d; s1 = i; p1 = r.pt; } } else inRun = false;
    run += d(c[i], c[i + 1]); if (run > MAX) break; }
  const st = s0 < 0 ? 0 : s0, en = s1 < 0 ? c.length - 2 : s1;
  let out = en < st ? c.slice() : [s0 < 0 ? c[0] : p0, ...c.slice(st + 1, en + 1), s1 < 0 ? c[c.length - 1] : p1];
  // petit détour près d'un arrêt (sens unique pour les voitures, voie de bus à contresens non connue) :
  // si l'arrêt est à moins de 300 m à vol d’oiseau mais nettement plus loin par le tracé (×1,3), on va tout droit
  const sc = (c2, end) => { const n = c2.length; if (n < 3) return c2; const rem = new Array(n).fill(0);
    for (let i = n - 2; i >= 0; i--) rem[i] = rem[i + 1] + d(c2[i], c2[i + 1]);
    for (let i = 0; i < n - 2; i++) { const dd = d(c2[i], end); if (dd < 300 && rem[i] > dd * 1.3 + 20) return [...c2.slice(0, i + 1), c2[n - 1]]; }
    return c2; };
  return out.length > 1 ? out : c;
}
/* v442 (Chris : suivre routes et rails, sans boucle ni dépassement) : un tronçon entre deux
   arrêts dont le tracé fait un grand détour (boucle à sens unique du tram lue dans l'autre sens,
   ex. Mercier/Bel-Air et dépassement Eaux-Vives Frank-Thomas le 24.12, ou tronçon OSRM en boucle)
   est d'abord coupé au premier passage près de l'arrêt d'arrivée, sinon remplacé par le segment
   direct entre les deux arrêts. Les autres tronçons gardent leur tracé route/rails inchangé. */
/* v471 (Veyrier, village 25.12 00 h 34) : éperon aller-retour du tracé (branche vers un quai/une impasse
   puis retour au même carrefour) supprimé. On ne retire que l'excursion qui retrace son chemin :
   retour à moins de 15 m du point de départ de la branche après 40 à 400 m, excursion presque
   rectiligne (écart latéral < 15 m de l'axe carrefour→pointe). Un giratoire, courbe large, est gardé. */
function despikeGeom(c) {
  if (!c || c.length < 4) return c;
  const kx = Math.cos(c[0][1] * Math.PI / 180), dm = (p, q) => Math.hypot((p[0] - q[0]) * kx, p[1] - q[1]) * 111320;
  const res = [];
  for (const p of c) {
    if (!res.length) { res.push(p); continue; }
    if (dm(res[res.length - 1], p) < 1) continue;
    let cut = -1, run = dm(res[res.length - 1], p);
    for (let j = res.length - 2; j >= Math.max(0, res.length - 200); j--) {
      run += dm(res[j], res[j + 1]);
      if (run > 400) break;
      if (run < 40 || dm(res[j], p) > 15) continue;
      /* pointe de l'excursion et écart latéral maximal à l'axe carrefour → pointe */
      let tip = j, td = 0;
      for (let i = j + 1; i < res.length; i++) { const d = dm(res[j], res[i]); if (d > td) { td = d; tip = i; } }
      if (td < 20) continue;
      const A = res[j], B = res[tip], vx = (B[0] - A[0]) * kx, vy = B[1] - A[1], L = Math.hypot(vx, vy) || 1e-9;
      let lat = 0;
      for (let i = j + 1; i < res.length; i++) lat = Math.max(lat, Math.abs(((res[i][0] - A[0]) * kx) * vy - (res[i][1] - A[1]) * vx) / L * 111320);
      if (lat < 15 && run < td * 2.7) { cut = j; break; }
    }
    if (cut >= 0) { res.length = cut + 1; if (dm(res[res.length - 1], p) >= 1) res.push(p); }
    else res.push(p);
  }
  return res.length > 1 ? res : c;
}
/* v476 (R12 Baulmes -> Ste-Croix 25.12 00 h 56, tracé droit hors rails) : une voie ferrée
   en lacets fait légitimement beaucoup plus que la distance à vol d'oiseau entre deux gares
   (Vuiteboeuf -> Ste-Croix : ratio > 1,75). Le seuil anti-boucle v442/v474, pensé pour les
   boucles bus/tram en ville, remplaçait alors le tracé rails par un segment direct. Train,
   métro, funiculaire et téléphérique : aucun seuil de détour, jamais de droite à la place
   des rails ; bus/tram inchangés (rectangle v474 rejeté). */
const railType476 = (t) => t === 2 || (t >= 100 && t < 200) || t === 1 || (t >= 400 && t < 500) || t === 7 || t === 1400 || t === 5 || t === 6 || (t >= 1300 && t < 1400);
function sanitizeSeg(c, a, b, rtype) {
  if (!c || c.length < 3) return c;
  const kx = Math.cos(a[1] * Math.PI / 180), dm = (p, q) => Math.hypot((p[0] - q[0]) * kx, p[1] - q[1]) * 111320;
  const plen = (x) => { let L = 0; for (let i = 1; i < x.length; i++) L += dm(x[i - 1], x[i]); return L; };
  const direct = dm(a, b), limit = railType476(rtype) ? Infinity : direct * 1.75 + 300; /* v476 : rails jamais remplacés par une droite, quel que soit le ratio lacets/direct ; v474 rectangle bus/tram rejeté */
  if (plen(c) <= limit) return despikeGeom(c); /* v471 : éperon aller-retour retiré, giratoire gardé */
  /* dépassement : le tracé passe près de l'arrêt d'arrivée puis repart (boucle terminus) :
     couper au premier passage près de b, après le dernier passage près de a */
  let ia = 0; for (let i = 0; i < c.length; i++) if (dm(c[i], a) < 60) ia = i;
  for (let i = ia + 1; i < c.length; i++) if (dm(c[i], b) < 60) { const sub = [a, ...c.slice(ia + 1, i), b]; if (plen(sub) <= limit) return sub; break; }
  return [a, b]; /* boucle entre les deux arrêts : segment direct, pas de boucle dessinée */
}
function sanitizeGeom(c, pts, rtype) { /* même contrôle sur un tracé entier (pfaedle/GTFS), tronçon par tronçon entre arrêts */
  if (!c || c.length < 3 || !pts || pts.length < 2) return c;
  const kx = Math.cos(pts[0][1] * Math.PI / 180), dm = (p, q) => Math.hypot((p[0] - q[0]) * kx, p[1] - q[1]) * 111320;
  const idx = []; let from = 0;
  for (const st of pts) { let bi = from, bd = Infinity; for (let i = from; i < c.length; i++) { const d = dm(c[i], st); if (d < bd) { bd = d; bi = i; } } idx.push(bi); from = bi; }
  if (idx.at(-1) <= idx[0]) return c;
  const out = [];
  for (let j = 0; j + 1 < pts.length; j++) { const sub = sanitizeSeg(c.slice(idx[j], idx[j + 1] + 1), pts[j], pts[j + 1], rtype); /* v476 */
    for (const pt of sub) { const last = out[out.length - 1]; if (!last || dm(last, pt) > 1) out.push(pt); } }
  return out.length > 1 ? clipExact(out, pts) : c; /* v475 : jamais au-delà de la descente */
}
// Tracés des lignes : section « sh » du moteur adresses & lieux (geo/<pays>/manifest.json → engine.off.sh)
function shEngine(env, cc, rk) { const mk = 'eng:' + cc + '/' + (rk || ''); let p = mem.geoSh.get(mk); if (p !== undefined) return p;
  p = (async () => { const mo = await env.BUCKET.get(`geo/${cc}/manifest.json`).catch(() => null); if (!mo) return null;
    const m = JSON.parse(new TextDecoder().decode(await bytesOf(mo))), e0 = m && m.engine, e = e0 && e0.reg ? rk && e0.reg[rk] : e0; if (!e || !e.off || (!e.off.shi && !e.off.sh)) return null;
    if (!e.off.shi) { /* ancien format (avant v288) : section « sh » dans le fichier entier décompressé, lu jusqu'à la prochaine indexation du pays */
      const o = await env.BUCKET.get(`geo/${cc}/o/${e.h}.bin`).catch(() => null); if (!o) return null;
      let w = await bytesOf(o); if (w[0] !== 1) w = await unbr(w, 'br').catch(() => w);
      const u = w.subarray(e.off.sh[0], e.off.sh[0] + e.off.sh[1]); let q = 0;
      const get = () => { let x = 0, sh = 0, b; do { b = u[q++]; x |= (b & 127) << sh; sh += 7; } while (b & 128); return x >>> 0; }, gz = () => { const x = get(); return (x >>> 1) ^ -(x & 1); };
      const n = get(), H = new Uint32Array(n), N = new Int32Array(n), S = new Int32Array(n + 1); let ph = 0;
      for (let i = 0; i < n; i++) H[i] = ph = (ph + get()) >>> 0;
      for (let i = 0; i < n; i++) { N[i] = get(); S[i + 1] = S[i] + N[i]; }
      const C = new Int32Array(S[n] * 2); for (let i = 0; i < C.length; i++) C[i] = gz();
      return { H, S, C, n, old: true }; }
    /* un seul fichier par région : tous les tracés OSM des parcours de la région */
    const all = await rangeOf(env, `geo/${cc}/o/${e.h}.bin`, e.off.shi[0], e.off.sh[1]).catch(() => null); if (!all) return null;
    const u = await unbr(all.subarray(0, e.off.shi[1]), 'br').catch(() => null); if (!u) return null;
    let q = 0; const get = () => { let x = 0, sh = 0, b; do { b = u[q++]; x |= (b & 127) << sh; sh += 7; } while (b & 128); return x >>> 0; };
    const n = get(), H = new Uint32Array(n), O = new Int32Array(n + 1); let ph = 0, pos = e.off.shi[1];
    for (let i = 0; i < n; i++) { H[i] = ph = (ph + get()) >>> 0; O[i] = pos; pos += get(); } O[n] = pos;
    return { H, O, n, all, cache: new Map() }; })().catch(() => null);
  mem.geoSh.set(mk, p);
  p.then((v) => { if (!v && mem.geoSh.get(mk) === p) mem.geoSh.delete(mk); }); /* v432 : absence non gardée pour la visite (comme pfaedle v427) : premier calcul avant l'arrivée du groupé/manifeste = tracés droits approche + parcours jusqu'à libération mémoire, repoussée carte ouverte. Réessai local, aucun appel R2 en plus si les sections sont là. */
  return p; }
async function shLookup(env, P, h, a) { let lo = 0, hi = P.n - 1; while (lo <= hi) { const m = (lo + hi) >> 1; if (P.H[m] < h) lo = m + 1; else if (P.H[m] > h) hi = m - 1; else {
    if (P.old) { const out = []; let la = Math.round(a[1] * 1e5), ln = Math.round(a[0] * 1e5); for (let k = P.S[m]; k < P.S[m + 1]; k++) { la += P.C[2 * k]; ln += P.C[2 * k + 1]; out.push([ln / 1e5, la / 1e5]); } return out; }
    let out = P.cache.get(h); if (out) return out;
    const u = await unbr(P.all.subarray(P.O[m], P.O[m + 1]), 'br').catch(() => null); if (!u) return null;
    let q = 0; const get = () => { let x = 0, sh = 0, b; do { b = u[q++]; x |= (b & 127) << sh; sh += 7; } while (b & 128); return x >>> 0; }, gz = () => { const x = get(); return (x >>> 1) ^ -(x & 1); };
    const cnt = get(); out = []; let la = Math.round(a[1] * 1e5), ln = Math.round(a[0] * 1e5);
    for (let k = 0; k < cnt; k++) { la += gz(); ln += gz(); out.push([ln / 1e5, la / 1e5]); }
    P.cache.set(h, out); return out; } }
  return null; }
async function geoShape(env, I, rtype, pts) {
  const k = segKind(rtype); let cc = String(I.country || '').toUpperCase(); const cfg = await config(env).catch(() => []); if (!cc) { const f = cfg.find((x) => x.id === I.id); cc = String(f?.country || '').toUpperCase(); } if (!k || !cc || pts.length < 2) return null;
  /* v494 (Bâle 26.12 : 200/240/S6 droits hors route/rails) : les lignes
     transfrontalières viennent souvent de la source du pays voisin (DELFI DE
     à Bâle), dont les tracés ne sont pas publiés (DE : adresses/POI/couleurs
     seuls), alors que le même tronçon est tracé dans le pack du pays traversé
     (CH, région de Bâle). Repli : autres pays installés dont le manifeste est
     déjà là (lecture locale, aucun appel sauf la région traversée du pays qui
     répond, comme avant), coordonnées d'arrêts cherchées aussi à ±3e-5°
     près car deux sources ne placent pas le même arrêt au même 1e-5°. */
  const cands = [cc, ...new Set(cfg.map((x) => String(x.country || '').toUpperCase()).filter((x) => x && x !== cc))];
  const keyOf = (a, b) => fnv(k + a[0].toFixed(5) + ',' + a[1].toFixed(5) + ';' + b[0].toFixed(5) + ',' + b[1].toFixed(5));
  const tryPack = async (cand, a, b, variants) => {
    const pack = await shEngine(env, cand, Math.floor(a[1] * 2) + '_' + Math.floor(a[0] * 2)).catch(() => null);
    if (!pack) return null;
    let enc = await shLookup(env, pack, keyOf(a, b), a);
    if (enc || !variants) return enc;
    if (!pack.set) pack.set = new Set(pack.H);
    for (let dax = -3; dax <= 3 && !enc; dax++) for (let day = -3; day <= 3 && !enc; day++)
      for (let dbx = -3; dbx <= 3 && !enc; dbx++) for (let dby = -3; dby <= 3 && !enc; dby++) {
        if (!dax && !day && !dbx && !dby) continue;
        const a2 = [a[0] + dax * 1e-5, a[1] + day * 1e-5], b2 = [b[0] + dbx * 1e-5, b[1] + dby * 1e-5], h2 = keyOf(a2, b2);
        if (pack.set.has(h2)) enc = await shLookup(env, pack, h2, a2);
      }
    return enc;
  };
  let out = []; let any = false;
  for (let j = 0; j + 1 < pts.length; j++) {
    const a = pts[j], b = pts[j + 1];
    let enc = null;
    for (const cand of cands) { enc = await tryPack(cand, a, b, cand !== cc); if (enc) break;
      const er = await tryPack(cand, b, a, cand !== cc); if (er) { enc = er.slice().reverse(); break; } }
    if (enc) { const sg = sanitizeSeg(trimSeg(enc, a, b), a, b, rtype), /* v476 : type transmis, rails non droits */ /* v442 */ dm0 = (p, q) => Math.hypot((p[0] - q[0]) * Math.cos(q[1] * Math.PI / 180), p[1] - q[1]) * 111320;
      /* tracé calculé sur la carte d'un seul pays : il s'arrête à la frontière → on rejoint l'arrêt (sinon la ligne s'arrête « n'importe où ») */
      const fa = sg.length ? dm0(sg[0], a) : 1e9, fb = sg.length ? dm0(sg[sg.length - 1], b) : 1e9;
      if (fa > 2000 && fb > 2000) { out.push(a, b); mem.shMiss = (mem.shMiss || 0) + 1; continue; } // tronçon entièrement hors de la carte du pays (ex. Aix → Chambéry tracé près de la frontière suisse) : ligne droite
      if (fa > 200) sg.unshift(a); if (fb > 200) sg.push(b);
      out.push(...sg); any = true; mem.shHit = (mem.shHit || 0) + 1; } else { out.push(a, b); mem.shMiss = (mem.shMiss || 0) + 1; } // tracé posé sur la route (sinon ligne droite entre arrêts)
  }
  if (!any) return null;
  const res = clipExact(despikeGeom(out), pts); /* v471 éperon retiré ; v475 coupe exacte montée/descente */
  return res.length > 1 ? res : null;
}
// Tracé d'un tronçon de course : celui de la source s'il est détaillé, sinon celui posé sur la route / les voies (OSRM).
// Beaucoup de sources (trains suisses notamment) donnent un « tracé » qui relie simplement les gares en ligne droite.
const pfCache = new Map(), pfLogged = new Set();
// Le moteur du téléphone ne garde pas l'identifiant GTFS de la course : tr[0] vaut « # » + numéro
// (tripHash tronqué à 40 bits, comme le temps réel dans rt.js). trips.txt pfaedle, lui, contient
// l'identifiant texte : on indexe donc chaque course sous les deux clés, sinon aucune ne correspond.
const pfHash = (s) => { let h1 = 0xdeadbeef, h2 = 0x41c6ce57; s = String(s); for (let i = 0; i < s.length; i++) { const c = s.charCodeAt(i); h1 = Math.imul(h1 ^ c, 2654435761); h2 = Math.imul(h2 ^ c, 1597334677); } h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909); h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909); return '#' + ((4294967296 * (2097151 & h2) + (h1 >>> 0)) % 1099511627776); };
const pfLogOnce = (k, t) => { if (pfLogged.has(k)) return; pfLogged.add(k); if (typeof window !== 'undefined' && window.bdLog) window.bdLog(t); };
async function brText(r) { const u = new Uint8Array(await r.arrayBuffer());
  if (u[0] === 0x7b || u[0] === 0x74 && u[1] === 0x72) return new TextDecoder().decode(u); // déjà décompressé par le navigateur (JSON ou trips.txt)
  try { return new TextDecoder().decode(await unbr(u, 'br')); } catch { return new TextDecoder().decode(u); } } // R2 public ne renvoie pas toujours Content-Encoding: br, décompression côté téléphone
async function pfFetch(url, opt) { /* v315 : section du fichier régional unique si présente, sinon réseau */
  try { if (typeof window !== 'undefined' && window.bdRegionReady && !window.bdRegionSections) await window.bdRegionReady().catch(() => null); /* v321 : attendre le fichier régional (packs voisins inclus) avant tout pack séparé */
    const m = /\/(geo\/[^?#]+)$/.exec(url); const sec = m && !(opt && opt.cache === 'reload') && typeof window !== 'undefined' && window.bdRegionSections && window.bdRegionSections.get(decodeURIComponent(m[1])); /* relecture forcée après incohérence : réseau, pas la section périmée */
    if (sec) return new Response(sec.slice(), { status: 200 });
    /* v409 : pack/index pfaedle absent du groupé chargé : UN appel groupé régional
       (tracés OSM + pfaedle + marche), jamais un appel par pack. */
    const gm = m && /^geo\/([A-Z]{2})\/pfaedle\/[^/]+\/reg\/(-?\d+_-?\d+)\.br$/.exec(decodeURIComponent(m[1]));
    if (gm && typeof window !== 'undefined' && window.bdMapGrouped && await window.bdMapGrouped(gm[1], gm[2])) {
      const s2 = window.bdRegionSections.get(decodeURIComponent(m[1]));
      if (s2) return new Response(s2.slice(), { status: 200 }); }
    if (m && typeof window !== 'undefined') return new Response(null, { status: 404 }); } catch {} /* v410 : aucun appel geo séparé sur le téléphone */
  return fetch(url, opt); }
async function pfaedleShape(env, I, tr, B, i0, i1) {
  try { if (typeof localStorage !== 'undefined' && localStorage.getItem('bd_show_map_btn') === '0') return null; } catch {} /* v353 : carte désactivée = aucun tracé téléchargé */
  let cc = String(I.country || '').toUpperCase(); if (!cc) { const f = (await config(env)).find((x) => x.id === I.id); cc = String(f?.country || '').toUpperCase(); } if (!cc || typeof fetch === 'undefined') { pfLogOnce('nocc:' + I.id, 'tracé pfaedle : pays introuvable pour ' + I.id); return null; }
  const key = cc + '/' + I.id;
  const load = async (reload) => { try {
      const base = 'https://pub-a30426a765f644d5abe4071160287a10.r2.dev/geo/' + cc + '/pfaedle/' + encodeURIComponent(I.id) + '/';
      const ri = await pfFetch(base + 'shapes-index.json.br', reload ? { cache: 'reload' } : undefined);
      if (!ri.ok) return null;
      const J = JSON.parse(await brText(ri)), trips = new Map();
      for (const [k, v] of Object.entries(J.q || {})) trips.set('seq:' + k, v);
      return { trips, index: J.s || J, fmt: J.f || 0, base, cache: new Map(), packs: new Map() };
    } catch { return null; } };
  let P = pfCache.get(key);
  if (!P) { P = load(false); pfCache.set(key, P); }
  let data = await P; if (!data) { /* v427 : absence NON gardée pour la visite. Le premier calcul peut précéder
       l'arrivée du groupé régional (ou lire l'ancien groupé sans pfaedle) ; garder ce null jusqu'à la
       libération mémoire, repoussée tant que la carte est ouverte (v422), laissait le tracé droit
       même après publication. Réessai gratuit : pfFetch sert les sections du groupé ou répond 404
       localement, sans appel R2 supplémentaire. */
    pfCache.delete(key); pfLogOnce(key + ':files', 'tracé pfaedle : fichiers introuvables pour ' + key); return null; }
  const seqKey = 'seq:' + tr[4].map((x) => B.s[x[0]][0]).join(',');
  const lookup = () => data.trips.get(tr[0]) || data.trips.get(seqKey);
  // Un tronçon (ou, ancien format, un tracé entier) lu dans le pack régional téléchargé une fois
  const readPiece = async (sid, e, attempt) => {
    let c = data.cache.get(sid); if (c && !attempt) return c;
    let u;
    const rk = Array.isArray(lookup()) ? e[1] : e[2], off = Array.isArray(lookup()) ? e[2] : e[3], len = Array.isArray(lookup()) ? e[0] : e[1];
    if (rk && data.fmt >= 2) { /* pack en un seul Brotli 11 : téléchargé et décompressé une fois, tronçons lus par offset brut */
      let pk = data.packs.get(rk);
      if (!pk || attempt) { pk = (async () => { const r = await pfFetch(data.base + 'reg/' + rk + '.br', attempt ? { cache: 'reload' } : undefined); return r.ok ? await unbr(new Uint8Array(await r.arrayBuffer()), 'br') : null; })(); data.packs.set(rk, pk); }
      const all = await pk; if (!all) throw new Error('pack région absent');
      if (data.fmt >= 3) { /* v470 : tronçon binaire exact 1e-6°, tous les sommets pfaedle */
        const u = all.subarray(off, off + len); let q = 0;
        const get = () => { let x = 0, sh = 0, b; do { b = u[q++]; x |= (b & 127) << sh; sh += 7; } while (b & 128); return x >>> 0; };
        const gz = () => { const x = get(); return (x >>> 1) ^ -(x & 1); };
        if (get() !== +sid) throw new Error('index périmé');
        const cnt = get(); c = []; let la = 0, lo = 0;
        for (let k = 0; k < cnt; k++) { la += gz(); lo += gz(); c.push([lo / 1e6, la / 1e6]); }
      } else {
      const lines = new TextDecoder().decode(all.subarray(off, off + len)).trim().split('\n');
      if (lines[0] !== String(sid)) throw new Error('index périmé'); // réindexation entre index et pack
      c = lines.slice(1).map((l) => { const x = l.split(','); return [+x[1], +x[0]]; }); }
      data.cache.set(sid, c); return c;
    } else if (rk) { /* ancien format : un membre Brotli par tracé/tronçon dans le pack régional */
      let pk = data.packs.get(rk);
      if (!pk || attempt) { pk = (async () => { const r = await pfFetch(data.base + 'reg/' + rk + '.br', attempt ? { cache: 'reload' } : undefined); return r.ok ? new Uint8Array(await r.arrayBuffer()) : null; })(); data.packs.set(rk, pk); }
      const all = await pk; if (!all) throw new Error('pack région absent');
      u = all.subarray(off, off + len);
    } else { throw new Error('ancien format pfaedle hors groupé'); const r = await fetch(data.base + 'shapes.txt.br', { cache: 'no-store', headers: { Range: `bytes=${e[0]}-${e[0] + e[1] - 1}` } }); /* v410 */
      if (!r.ok && r.status !== 206) throw new Error('range ' + r.status);
      u = new Uint8Array(await r.arrayBuffer());
      if (r.status === 200 && u.length > e[1]) u = u.subarray(e[0], e[0] + e[1]); }
    const txt = new TextDecoder().decode(await unbr(u, 'br'));
    const lines = txt.trim().split('\n');
    if (lines[0].split(',')[0] !== String(sid)) throw new Error('index périmé'); // réindexation entre index et pack
    c = lines.map((l) => { const x = l.split(','); return [+x[2], +x[1]]; });
    data.cache.set(sid, c); return c; };
  let c = null;
  for (let attempt = 0; !c && attempt < 2; attempt++) { try {
      const v = lookup();
      if (!v) { pfLogOnce(key + ':' + tr[0], 'tracé pfaedle : course ' + tr[0] + ' absente de l index pfaedle (' + key + ')'); return null; }
      if (Array.isArray(v)) { /* nouveau format : tronçons entre arrêts, recollés dans l'ordre du parcours */
        const ids = v.length === tr[4].length - 1 ? v.slice(i0, i1) : v;
        c = []; let anySeg = false;
        for (let k = 0; k < ids.length; k++) { const sid = ids[k]; let seg = null;
          try { const e = data.index[sid]; if (!e) throw new Error('tronçon absent'); seg = await readPiece(sid, e, attempt); }
          catch (e) { if (!attempt || ids.length !== i1 - i0) throw e; /* 1er essai : relecture forcée (index périmé) ; ensuite v428 : un tronçon manquant (pack hors groupé) ne droit plus toute la course, avant montée et après descente compris, seul ce tronçon relie ses deux arrêts */
            const A2 = B.s[tr[4][i0 + k][0]], Z2 = B.s[tr[4][i0 + k + 1][0]]; seg = [[A2[3], A2[2]], [Z2[3], Z2[2]]]; }
          if (seg.length > 2) anySeg = true;
          for (const pt of seg) { const last = c[c.length - 1];
            if (!last || Math.abs(last[0] - pt[0]) > 1e-9 || Math.abs(last[1] - pt[1]) > 1e-9) c.push(pt); } }
        if (!anySeg && ids.length === i1 - i0) c = []; /* aucun tronçon réel : laisser OSM/GTFS essayer */
      } else { const e = data.index[v]; if (!e) return null; c = await readPiece(v, e, attempt); } /* ancien format : tracé entier */
    } catch { if (attempt) return null; pfCache.delete(key); data = await load(true); /* index + pack relus en force une fois */
      if (!data) return null; pfCache.set(key, Promise.resolve(data)); c = null; } }
  if (!c || c.length < 2) return null;
  const st = tr[4], A = B.s[st[i0][0]], Z = B.s[st[i1][0]];
  const near = (s, from) => { let bi = from, bd = Infinity; for (let i = from; i < c.length; i++) { const dd = (c[i][0] - s[3]) ** 2 + (c[i][1] - s[2]) ** 2; if (dd < bd) { bd = dd; bi = i; } } return bi; };
  let p0 = near(A, 0), p = p0;
  for (let j = i0 + 1; j < i1; j++) p = near(B.s[st[j][0]], p);
  const p1 = near(Z, p); if (p1 <= p0) return null;
  const proj = (s, i) => { let best = c[i], bd = Infinity;
    for (const j of [i - 1, i]) { if (j < 0 || j + 1 >= c.length) continue; const [x0, y0] = c[j], dx = c[j + 1][0] - x0, dy = c[j + 1][1] - y0, L = dx * dx + dy * dy || 1e-12;
      const t = Math.max(0, Math.min(1, ((s[3] - x0) * dx + (s[2] - y0) * dy) / L)), q = [x0 + dx * t, y0 + dy * t], d = (q[0] - s[3]) ** 2 + (q[1] - s[2]) ** 2;
      if (d < bd) { bd = d; best = q; } } return best; };
  return [proj(A, p0), ...c.slice(p0 + 1, p1), proj(Z, p1)]; /* coupé à hauteur des arrêts de montée et de descente */
}
async function legShapeCore(env, I, tr, r, B, i0, i1) {
  try { if (typeof localStorage !== 'undefined' && localStorage.getItem('bd_show_map_btn') === '0') return null; } catch {} /* v388 : carte désactivée = aucun tracé téléchargé, OSM compris (avant : geoShape sans garde-fou, 8-12 régions geo par calcul, capture 01 h 26) */
  const st = tr[4], S = (j) => B.s[st[j][0]];
  // tracé de la source s'il est détaillé (il suit le vrai parcours du bus, ex. TPG) ; sinon celui posé sur la route / les voies
  const pf = await pfaedleShape(env, I, tr, B, i0, i1).catch(() => null);
  const pts = st.slice(i0, i1 + 1).map((s) => [B.s[s[0]][3], B.s[s[0]][2]]);
  if (pf && pf.length >= 2) { const pf2 = sanitizeGeom(pf, pts, r[2]); /* v476 */ /* v442 */
    /* v468 (Sierne 24.12 : approche verte coupant le giratoire, marche bleue suivant les chemins) :
       un tracé pfaedle grossier (longues cordes dans les virages, simplification ancienne) ne doit pas
       écraser la géométrie OSM déjà téléchargée dans le groupé si celle-ci suit le même itinéraire en
       plus fin. Aucun appel R2 ajouté : geoShape lit les sections déjà là. Garde-fous : même longueur
       à 25 % près et points pfaedle à moins de 40 m du tracé OSM, sinon pfaedle (itinéraire réel) gagne. */
    const dm468 = (p, q) => Math.hypot((p[0] - q[0]) * Math.cos(q[1] * Math.PI / 180), p[1] - q[1]) * 111320;
    const stats468 = (c) => { let L = 0, mx = 0; for (let i = 1; i < c.length; i++) { const d = dm468(c[i - 1], c[i]); L += d; if (d > mx) mx = d; } return { L, mx }; };
    const sp = stats468(pf2);
    /* v474 (17 Grange-Canal 25.12 00 h 45, rectangle hors route) : un pfaedle en grand détour
       rectangulaire n'écrase plus l'OSM routé entre les mêmes arrêts. Si le pfaedle dépasse
       largement la distance entre arrêts et que l'OSM déjà téléchargé suit les arrêts en
       nettement plus court, l'OSM gagne, même si les points du rectangle sont loin de lui. */
    const direct474 = pts.slice(1).reduce((L,p,i)=>L+dm468(pts[i],p),0);
    if (!railType476(r[2]) && sp.L > direct474*1.6+250) { /* v476 : un pfaedle rails en lacets n'est jamais remplacé par un OSM plus court */ const g474 = await geoShape(env, I, r[2], pts).catch(()=>null);
      if (g474 && g474.length>=2) { const sg474=stats468(g474);
        if (sg474.L < sp.L*0.75 && sg474.L <= direct474*1.5+250) { mem.shSrc='OSM routé (pfaedle détour rejeté)';
          if (typeof window!=='undefined' && window.bdLog) window.bdLog('tracé : OSM routé, détour pfaedle rejeté ('+Math.round(sp.L)+' m contre '+Math.round(sg474.L)+' m)');
          return clipExact(g474, pts); } } }
    /* v470 (Sierne 25.12 00 h 17, vert coupant encore le giratoire) : mécanisme exact.
       Une corde pfaedle ne se voit pas à sa longueur (une ligne droite routière fait aussi
       100 m) mais à l'écart entre la géométrie OSM routée et la corde : si l'OSM déjà
       téléchargé suit le même itinéraire (longueur à 25 % près, sommets pfaedle à < 40 m
       de l'OSM) et s'écarte de plus de 2,5 m des cordes pfaedle, c'est l'OSM exact qui est
       dessiné. Aucune densification inventée : on ne rajoute jamais de points interpolés
       sur une corde, seuls les vrais sommets de la route/voie comptent. Aucun appel R2
       ajouté : geoShape lit les sections du groupé déjà là. */
    if (sp.mx > 20) { const g0 = await geoShape(env, I, r[2], pts).catch(() => null);
      if (g0 && g0.length >= 2) { const sg = stats468(g0);
        const near468 = (p, c) => { let bd = Infinity; for (let i = 1; i < c.length; i++) { const A = c[i - 1], Bx = c[i], vx = Bx[0] - A[0], vy = Bx[1] - A[1], L2 = vx * vx + vy * vy || 1e-12;
          const t = Math.max(0, Math.min(1, ((p[0] - A[0]) * vx + (p[1] - A[1]) * vy) / L2)); bd = Math.min(bd, dm468(p, [A[0] + vx * t, A[1] + vy * t])); } return bd; };
        const dev = Math.max(...g0.map((p) => near468(p, pf2))); /* écart max route réelle ↔ cordes pfaedle */
        if (dev > 2.5 && Math.abs(sg.L - sp.L) <= Math.max(150, sp.L * 0.25) && pf2.every((p) => near468(p, g0) < 40)) {
          mem.shSrc = 'OSM exact (' + g0.length + ' pts, écart corde pfaedle ' + dev.toFixed(1) + ' m)';
          if (typeof window !== 'undefined' && window.bdLog) window.bdLog('tracé : OSM exact ' + g0.length + ' pts (corde pfaedle écart ' + dev.toFixed(1) + ' m)');
          return clipExact(g0, pts); } } }
    mem.shSrc = 'pfaedle shapes.txt (' + pf2.length + ' pts)'; if (typeof window !== 'undefined' && window.bdLog) window.bdLog('tracé : pfaedle ' + pf2.length + ' pts'); return clipExact(pf2, pts); }
  mem.shHit = 0; mem.shMiss = 0;
  const g = await geoShape(env, I, r[2], pts).catch(() => null);
  if (g && g.length >= 2) { mem.shSrc = 'OSRM (' + g.length + ' pts)'; if (typeof window !== 'undefined' && window.bdLog) window.bdLog('tracé : OSM ' + g.length + ' pts'); return clipExact(g, pts); }
  const src = tr[5] >= 0 ? await shapeSlice(env, I, tr[5], S(i0), S(i1), st.slice(i0 + 1, i1).map((s) => B.s[s[0]])).catch(() => null) : null;
  const src2 = src ? sanitizeGeom(src, st.slice(i0, i1 + 1).map((s) => [B.s[s[0]][3], B.s[s[0]][2]]), r[2]) : src; /* v476 */ /* v442 */
  mem.shSrc = src2 ? 'GTFS shapes.txt (' + src2.length + ' pts)' : 'aucun : lignes droites';
  return src2 ? clipExact(src2, pts) : src2;
}
/* v496 (41 Petit-Veyrier 26.12 12 h 45, tracé arrêté avant le giratoire malgré v491) :
   le tronçon stocké Quibières -> Petit-Veyrier finit au centroïde GTFS, accroché à la
   branche nord-est du giratoire, alors que le quai N est 110 m plus loin, sur la sortie
   sud-ouest, donc sur le tronçon SUIVANT (Petit-Veyrier -> La Salésienne). Aucune coupe
   ne peut prolonger une géométrie qui s'arrête avant le quai. On prolonge donc la
   géométrie du tronçon de 250 m au-delà de la descente (et avant la montée, même piège
   au départ) avec le tronçon voisin déjà publié, lecture locale des sections du groupé.
   La carte coupe ensuite au quai connu (index.html clipLegExact), sinon au centroïde
   comme avant : aucun dépassement dessiné sans quai connu. */
async function legShape(env, I, tr, r, B, i0, i1) {
  const g = await legShapeCore(env, I, tr, r, B, i0, i1);
  if (!g || g.length < 2) return g;
  const st = tr[4], S = (j) => [B.s[st[j][0]][3], B.s[st[j][0]][2]];
  const dm = (p, q) => Math.hypot((p[0] - q[0]) * Math.cos(q[1] * Math.PI / 180), p[1] - q[1]) * 111320;
  let out = g;
  try {
    if (i1 + 1 < st.length) { const nxt = await geoShape(env, I, r[2], [S(i1), S(i1 + 1)]).catch(() => null);
      if (nxt && nxt.length > 1) { let bi = 0, bd = Infinity;
        nxt.forEach((p, i) => { const d = dm(p, out[out.length - 1]); if (d < bd) { bd = d; bi = i; } });
        if (bd < 60) { const ext = []; let run = 0;
          for (let i = bi + 1; i < nxt.length && run < 250; i++) { run += dm(nxt[i - 1], nxt[i]); ext.push(nxt[i]); }
          if (ext.length) out = [...out, ...ext]; } } }
    if (i0 > 0) { const prv = await geoShape(env, I, r[2], [S(i0 - 1), S(i0)]).catch(() => null);
      if (prv && prv.length > 1) { let bi = 0, bd = Infinity;
        prv.forEach((p, i) => { const d = dm(p, out[0]); if (d < bd) { bd = d; bi = i; } });
        if (bd < 60) { const ext = []; let run = 0;
          for (let i = bi - 1; i >= 0 && run < 250; i--) { run += dm(prv[i], prv[i + 1]); ext.unshift(prv[i]); }
          if (ext.length) out = [...ext, ...out]; } } }
  } catch {}
  return out;
}
// Tracé d'une étape déjà affichée (la carte le redemande si la liste a été calculée avant que les tracés soient prêts)
async function legShapeEp(env, q) {
  const [id, ti] = String(q.get('trip') || '').split('|'), I = (await infos(env)).find((x) => x.id === id); if (!I) return json({});
  if (I.rt && I.rt[localYmd(I.tz, Date.now())]) await rtData(env, I, localYmd(I.tz, Date.now())).catch(() => null);
  const T2 = await trip(env, I, +ti); if (!T2) return json({}); const { tr, B } = T2, st = tr[4], r = B.r[tr[1]] || ['', '', 3];
  const near = (la, lo, from) => { let bi = -1, bd = Infinity; for (let j = from; j < st.length; j++) { const s = B.s[st[j][0]]; if (!s) continue; const d = (s[2] - la) ** 2 + (s[3] - lo) ** 2; if (d < bd) { bd = d; bi = j; } } return bi; };
  const i0 = near(+q.get('alat'), +q.get('alon'), 0), i1 = near(+q.get('blat'), +q.get('blon'), Math.max(0, i0 + 1)); if (i0 < 0 || i1 <= i0) return json({});
  const S = (j) => B.s[st[j][0]];
  const g = await legShape(env, I, tr, r, B, i0, i1);
  return json(g ? { points: encPoly(g), precision: 6 } : {});
}
// Correspondance : si la course continue vers un arrêt plus proche du prochain départ et que la correspondance reste possible,
// on descend à cet arrêt (moins de marche). Ex. bus jusqu'à « ancienne poste » au lieu de « Les Pièces » + 6 min à pied.
async function nearerAlight(env, it) {
  const L = it.legs; if (!L || L.length < 2) return it; let changed = false;
  for (let k = 0; k < L.length; k++) { const a = L[k]; if (!a || a.mode === 'WALK' || !a.tripId) continue;
    let n = k + 1; while (n < L.length && L[n].mode === 'WALK') n++; const N = L[n]; if (!N || !N.from) continue;
    const [fid, tiS, ymdS] = String(a.tripId).split('|'), I = (await infos(env)).find((x) => x.id === fid); if (!I || !ymdS) continue;
    const T0 = await trip(env, I, +tiS).catch(() => null); if (!T0) continue; const { tr, B } = T0, st = tr[4], base = dayBase(I.tz, +ymdS);
    const P = (j) => ({ lat: B.s[st[j][0]][2], lon: B.s[st[j][0]][3] }), near = (p, from) => { let bi = -1, bd = Infinity; for (let j = from; j < st.length; j++) { const d = km(P(j), p); if (d < bd) { bd = d; bi = j; } } return bi; };
    const i0 = near(a.from, 0), i1 = near(a.to, i0 + 1); if (i0 < 0 || i1 <= i0) continue;
    const dep = +new Date(N.startTime), cur = km(a.to, N.from); let best = -1, bd = cur - 0.05; // au moins 50 m de marche en moins
    for (let j = i1 + 1; j < st.length; j++) { const d = km(P(j), N.from), arr = base + st[j][1] * 1000 + (+new Date(a.endTime) - (base + st[i1][1] * 1000)); // même retard que l'arrêt prévu
      if (d < bd && arr + walkSec(d * 1000) * 1000 + 60e3 <= dep) { bd = d; best = j; } }
    if (best < 0) continue;
    const nl = await transitLeg(env, I, +tiS, +ymdS, i0, best).catch(() => null); if (!nl) continue;
    const mid = L.slice(k + 1, n).filter((l) => l.mode === 'WALK'), w = bd > 0.03 ? walkLeg({ ...nl.to }, { ...N.from }, +new Date(nl.endTime)) : null;
    L.splice(k, n - k, nl, ...(w ? [w] : [])); changed = true; void mid; }
  if (changed) { const st0 = L[0].startTime, en = L.at(-1).endTime; it.duration = Math.round((new Date(en) - new Date(st0)) / 1000); }
  return it;
}
async function transitLeg(env, I, ti, ymd, i0, i1, rtWait) { /* v526 : rtWait seulement pour /trip */
  const T0 = await trip(env, I, ti); if (!T0) return null; const { tr, B } = T0, st = tr[4], base = dayBase(I.tz, ymd);
  const feed = (await config(env).catch(() => [])).find((f) => f.id === I.id) || {}; /* v478 : pays/réseau/ville pour reconnaître la couleur OSM, Europe comprise */
  const rtData0 = await realtime(env, I.country, rtWait), live = applyRt(rtFor(rtData0, tr, st, base, B), st, base, B);
  const sched = st.map((s) => ({ a: base + s[1] * 1000, d: base + s[2] * 1000 })), L = live.stops;
  const r = B.r[tr[1]] || ['', '', 3, '', '', ''], S = (j) => B.s[st[j][0]];
  const P = (j) => place(I, S(j), st[j][0], S(j)[5], L[j], sched[j]);
  return {
    mode: modeOf(r[2]), from: P(i0), to: P(i1),
    startTime: iso(L[i0].d), endTime: iso(L[i1].a), scheduledStartTime: iso(sched[i0].d), scheduledEndTime: iso(sched[i1].a),
    duration: Math.round((L[i1].a - L[i0].d) / 1000), realTime: live.rt, rtState: live.rt ? 'live' : rtData0?._pending ? 'pending' : rtData0?._failed ? 'failed' : 'none', /* v526 */
    routeShortName: r[0] || r[1], routeLongName: r[1] || undefined, displayName: r[0] || r[1], routeColor: r[3] || undefined, routeTextColor: r[4] || undefined,
    agencyName: I.agencies?.[r[5]] || Object.values(I.agencies || {})[0] || '', country: I.country || feed.country || undefined,
    network: feed.network || undefined, city: feed.city || undefined, headsign: B.h[tr[3]] || S(st.length - 1)[1],
    tripId: `${I.id}|${ti}|${ymd}`,
    intermediateStops: st.slice(i0 + 1, i1).map((_, k) => P(i0 + 1 + k)),
    legGeometry: { points: encPoly((await legShape(env, I, tr, r, B, i0, i1)) || st.slice(i0, i1 + 1).map((s) => [B.s[s[0]][3], B.s[s[0]][2]])), precision: 6 },
    source: I.attribution || I.name,
  };
}

// ---------- Géométrie ----------
const km = (a, b) => { const R = 6371, dLa = ((b.lat - a.lat) * Math.PI) / 180, dLo = ((b.lon - a.lon) * Math.PI) / 180;
  const h = Math.sin(dLa / 2) ** 2 + Math.cos((a.lat * Math.PI) / 180) * Math.cos((b.lat * Math.PI) / 180) * Math.sin(dLo / 2) ** 2; return 2 * R * Math.asin(Math.sqrt(h)); };
const WALK = 1.2;
const walkSec = (m) => Math.round((m * 1.3) / WALK);
// Boucle inutile : on monte, on va au terminus et on revient en repassant par un arrêt déjà visité
// (ex. 8 jusqu'à Veyrier-Douane puis retour par Les Quibières) → on monte directement au passage de retour.
// Correspondance qui revient vers le départ (ex. 11 d'Aubert à Rieu puis retour à pied à Aubert pour le 20) :
// si on peut aller à pied directement à l'arrêt d'une étape suivante avant son départ, on supprime les étapes inutiles du début.
function skipBack(it) {
  const L = it.legs, o = L[0] && L[0].from; if (!o) return it;
  const T = L.map((l, i) => [l, i]).filter(([l]) => l.mode !== 'WALK'); if (T.length < 2) return it;
  for (let k = T.length - 1; k >= 1; k--) { const [t, i] = T[k], d = km(o, t.from) * 1000, need = walkSec(d) * 1000 + 60e3;
    const t0 = +new Date(L[0].startTime), dep = +new Date(t.startTime);
    if (d <= Math.max(400, km(o, T[0][0].from) * 1000 + 150) && dep - need >= Math.min(t0, Date.now() - 60e3)) {
      const w = walkLeg(o, t.from, dep - walkSec(d) * 1000); w.endTime = t.startTime; w.from = o;
      const legs = [w, ...L.slice(i)], st = w.startTime, en = legs.at(-1).endTime;
      return { ...it, legs, startTime: st, endTime: en, duration: Math.round((new Date(en) - new Date(st)) / 1000), transfers: T.length - 1 - k }; } }
  return it;
}
function dedupLoops(its) { const seen = new Set(); return its.map(cutLoops).map(skipBack).map(trimEnds).map(nearerBoard).filter((it) => { const k = it.legs.filter((l) => l.mode !== 'WALK').map((l) => l.tripId + '@' + l.from.name).join('>') + '|' + it.endTime; if (seen.has(k)) return false; seen.add(k); return true; }); }
// Correspondance à l'arrêt le plus proche (v486) : si la course suivante passe ensuite par un arrêt
// plus proche du point de descente, on monte là (moins de marche, départ plus tard, même arrivée).
// Ex. descente Genève 15:54, le 8 monté aux Grottes 16:05 repasse à gare Cornavin 16:08, à côté du train.
// Le moteur (arrivée au plus tôt par arrêt) montait au premier arrêt atteint à pied ; trimEnds ne
// corrigeait que la première étape. Ici toutes les correspondances, marche vérifiée possible.
function nearerBoard(it) {
  let L = it.legs.slice(), changed = false;
  for (let i = 0; i < L.length; i++) { const t = L[i]; if (!t || t.mode === 'WALK' || !(t.intermediateStops || []).length) continue;
    let pi = i - 1; while (pi >= 0 && L[pi].mode === 'WALK') pi--; const prev = L[pi]; if (!prev || prev.mode === 'WALK') continue;
    const from = prev.to, prevEnd = +new Date(prev.endTime), cur = walkSec(km(from, t.from) * 1000);
    let best = -1, bd = cur - 60; // au moins 1 min de marche en moins
    t.intermediateStops.forEach((p, k) => { if (!p.departure || p.cancelled) return; const d = walkSec(km(from, p) * 1000);
      if (d < bd && prevEnd + d * 1000 <= +new Date(p.departure)) { bd = d; best = k; } });
    if (best < 0) continue;
    const p = t.intermediateStops[best];
    const nl = { ...t, from: p, startTime: p.departure, scheduledStartTime: p.scheduledDeparture, intermediateStops: t.intermediateStops.slice(best + 1) };
    nl.duration = Math.round((new Date(nl.endTime) - new Date(nl.startTime)) / 1000);
    nl.legGeometry = sliceGeom(t, [p, ...nl.intermediateStops, nl.to]); /* v432 */
    const w = walkLeg({ ...from }, { ...p }, prevEnd);
    L.splice(pi + 1, i - pi, w, nl); i = pi + 2; changed = true; }
  if (!changed) return it;
  return { ...it, legs: L, startTime: L[0].startTime, endTime: L[L.length - 1].endTime, duration: Math.round((new Date(L[L.length - 1].endTime) - new Date(L[0].startTime)) / 1000) };
}
// Monter à l'arrêt le plus proche : si le bus passe ensuite par un arrêt plus proche de moi (ex. 41 à Sierne puis Les Quibières),
// on y monte directement (moins de marche, départ plus tard, même arrivée). Pareil à la fin : descendre là où il reste le moins à marcher.
function trimEnds(it) {
  let L = it.legs.slice(); const est = (a, b) => walkSec(km(a, b) * 1000);
  const fi = L.findIndex((l) => l.mode !== 'WALK');
  if (fi > 0 && L[fi - 1].mode === 'WALK' && (L[fi].intermediateStops || []).length) {
    const w0 = L[fi - 1], o = w0.from, t = L[fi], cur = est(o, t.from); let best = -1, bd = cur - 60;
    t.intermediateStops.forEach((p, k) => { if (!p.departure) return; const d = est(o, p); if (d < bd) { bd = d; best = k; } });
    if (best >= 0) { const p = t.intermediateStops[best], dur = Math.max(30, Math.round(w0.duration * (cur > 0 ? bd / cur : 1))), t0 = +new Date(p.departure) - dur * 1000;
      const nl = { ...t, from: p, startTime: p.departure, scheduledStartTime: p.scheduledDeparture, intermediateStops: t.intermediateStops.slice(best + 1) };
      nl.duration = Math.round((new Date(nl.endTime) - new Date(nl.startTime)) / 1000); nl.legGeometry = sliceGeom(t, [p, ...nl.intermediateStops, nl.to]); /* v432 */
      const nw = walkLeg(o, p, t0); nw.duration = dur; nw.endTime = p.departure; nw.from = w0.from;
      L.splice(fi - 1, 2, nw, nl); }
  }
  let li = -1; for (let i = L.length - 1; i >= 0; i--) if (L[i].mode !== 'WALK') { li = i; break; }
  if (li >= 0 && li === L.length - 2 && L[li + 1].mode === 'WALK' && (L[li].intermediateStops || []).length) {
    const t = L[li], w1 = L[li + 1], dst = w1.to, cur = est(t.to, dst), end0 = +new Date(t.endTime) + cur * 1000; let best = -1, be = end0 - 30000;
    t.intermediateStops.forEach((p, k) => { if (!p.arrival) return; const e = +new Date(p.arrival) + est(p, dst) * 1000; if (e < be) { be = e; best = k; } });
    if (best >= 0) { const p = t.intermediateStops[best], dur = Math.max(30, Math.round(w1.duration * (cur > 0 ? est(p, dst) / cur : 1)));
      const nl = { ...t, to: p, endTime: p.arrival, scheduledEndTime: p.scheduledArrival, intermediateStops: t.intermediateStops.slice(0, best) };
      nl.duration = Math.round((new Date(nl.endTime) - new Date(nl.startTime)) / 1000); nl.legGeometry = sliceGeom(t, [nl.from, ...nl.intermediateStops, p]); /* v432 */
      const nw = walkLeg(p, dst, +new Date(p.arrival)); nw.duration = dur; nw.endTime = new Date(+new Date(p.arrival) + dur * 1000).toISOString(); nw.to = w1.to;
      L.splice(li, 2, nl, nw); }
  }
  if (L === it.legs) return it;
  return { ...it, legs: L, startTime: L[0].startTime, endTime: L[L.length - 1].endTime, duration: Math.round((new Date(L[L.length - 1].endTime) - new Date(L[0].startTime)) / 1000) };
}
function cutLoops(it) {
  const L = it.legs;
  const norm = (x) => String(x || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z0-9]+/g, ' ').trim();
  // Même lieu : même arrêt, ou ≤ 120 m (même gare nommée autrement selon la source,
  // ex. « Basel Bad Bf » / « Basel, Badischer Bahnhof »), ou même nom à moins de 400 m (quais).
  const same = (a, b) => a && b && isFinite(a.lat) && isFinite(b.lat) &&
    ((a.stopId && a.stopId === b.stopId) || km(a, b) <= 0.12 || (norm(a.name) && norm(a.name) === norm(b.name) && km(a, b) < 0.4));
  const trunc = (li, p, k) => { const ni = { ...li, to: p, endTime: p.arrival, scheduledEndTime: p.scheduledArrival, intermediateStops: (li.intermediateStops || []).slice(0, k) };
    ni.duration = Math.round((new Date(ni.endTime) - new Date(ni.startTime)) / 1000);
    ni.legGeometry = sliceGeom(li, [ni.from, ...ni.intermediateStops, ni.to]); return ni; };
  const finish = (legs) => { const tl = legs.filter((l) => l.mode !== 'WALK');
    if (!legs.length || !tl.length) return null;
    return cutLoops({ ...it, legs, startTime: legs[0].startTime, endTime: legs.at(-1).endTime,
      duration: Math.round((new Date(legs.at(-1).endTime) - new Date(legs[0].startTime)) / 1000), transfers: Math.max(0, tl.length - 1) }); };
  /* v495 : boucle qui revient au même lieu (capture 26.12, Genève → Berlin ZOB :
     ICE Bern → Basel Bad Bf 16:23, bus 200 → Wittlingen, 240 → Lörrach, S6 → Basel
     Bad Bf 18:13, puis train 18:26). L'ancien contrôle ne regardait que les arrêts
     intermédiaires du dernier tronçon : ni sa destination, ni le point de montée du
     train suivant, ni un nom de gare différent selon la source — la boucle passait.
     Ici : si un tronçon monte ou descend en un lieu déjà visité plus tôt, on supprime
     tout ce qui sépare les deux passages et on attend sur place (arrivée finale
     inchangée, correspondance vérifiée possible à pied). */
  const T = L.map((l, i) => (l.mode !== 'WALK' ? i : -1)).filter((i) => i >= 0);
  for (let jj = T.length - 1; jj >= 1; jj--) { const j = T[jj], lj = L[j];
    for (const mode of ['from', 'to']) { const rp = mode === 'from' ? lj.from : lj.to; if (!rp) continue;
      const rt = +new Date(mode === 'from' ? lj.startTime : lj.endTime);
      const anchors = [];
      if (L[0] && L[0].from) anchors.push({ p: L[0].from, t: +new Date(L[0].startTime), pre: [], ii: -1, keep: false });
      for (let ii = 0; ii < jj; ii++) { const i = T[ii], li = L[i];
        anchors.push({ p: li.from, t: +new Date(li.startTime), pre: L.slice(0, i), ii, keep: false });
        (li.intermediateStops || []).forEach((p, k) => { if (p.arrival) anchors.push({ p, t: +new Date(p.arrival), pre: [...L.slice(0, i), trunc(li, p, k)], ii, keep: true }); });
        anchors.push({ p: li.to, t: +new Date(li.endTime), pre: L.slice(0, i + 1), ii, keep: true }); }
      for (const a of anchors) {
        const removed = mode === 'from' ? jj - a.ii - (a.keep ? 1 : 0) : jj - a.ii + (a.keep ? 0 : 1);
        if (removed < 1 || rt - a.t < 5 * 60e3 || !same(a.p, rp)) continue; // correspondance normale ou boucle trop courte : rien à couper
        let pre = a.pre.slice(), suffix = mode === 'from' ? L.slice(j) : L.slice(j + 1), walk = null;
        if (suffix.length && suffix[0].mode === 'WALK') { // marche finale repartie du lieu déjà visité
          suffix = [walkLeg(a.p, suffix[0].to, a.t), ...suffix.slice(1)]; }
        else if (suffix.length) { const nx = suffix[0], dep = +new Date(nx.startTime), d = km(a.p, nx.from) * 1000;
          if (d > 30) { const wd = walkSec(d);
            if (a.t + wd * 1000 + 60e3 > dep) continue; // marche impossible avant le départ : boucle gardée
            if (pre.length && pre.at(-1).mode === 'WALK') { const w = pre.pop(), d2 = km(w.from, nx.from) * 1000;
              walk = walkLeg(w.from, nx.from, dep - walkSec(d2) * 1000); }
            else walk = walkLeg(a.p, nx.from, pre.length ? a.t : dep - wd * 1000); }
          else if (pre.length && pre.at(-1).mode === 'WALK' && same(pre.at(-1).to, rp)) pre.pop(); }
        const out = finish([...pre, ...(walk ? [walk] : []), ...suffix]);
        if (out) return out; } } }
  for (let j = L.length - 1; j > 0; j--) { const lj = L[j]; if (lj.mode === 'WALK' || !lj.intermediateStops) continue;
    for (let i = 0; i < j; i++) { const li = L[i]; if (li.mode === 'WALK') continue;
      const cands = [li.from, ...(li.intermediateStops || []), li.to];
      // premier arrêt du trajet i (le plus tôt) que la course j repasse ensuite
      for (let c = 0; c < cands.length; c++) { const k = lj.intermediateStops.findIndex((p) => same(p, cands[c])); if (k < 0) continue;
        const nf = lj.intermediateStops[k], keepI = c > 0; // c=0 : on n'a pas besoin du trajet i du tout
        const nl = { ...lj, from: nf, startTime: nf.departure, scheduledStartTime: nf.scheduledDeparture, intermediateStops: lj.intermediateStops.slice(k + 1) };
        nl.duration = Math.round((new Date(nl.endTime) - new Date(nl.startTime)) / 1000);
        nl.legGeometry = sliceGeom(lj, [nf, ...nl.intermediateStops, nl.to]); /* v432 */
        let pre = L.slice(0, i);
        if (keepI) pre.push(trunc(li, cands[c], c - 1));
        else if (pre.length && pre.at(-1).mode === 'WALK') { const w = pre.pop(); pre.push(walkLeg(w.from, nf, +new Date(nf.departure) - w.duration * 1000)); }
        const legs = [...pre, nl, ...L.slice(j + 1)], tl = legs.filter((l) => l.mode !== 'WALK');
        return cutLoops({ ...it, legs, startTime: legs[0].startTime, duration: Math.round((new Date(it.endTime) - new Date(legs[0].startTime)) / 1000), transfers: Math.max(0, tl.length - 1) }); }
    } }
  return it;
}
function walkLeg(a, b, t0) {
  const m = km(a, b) * 1000, d = walkSec(m);
  return { mode: 'WALK', from: { name: a.name || 'START', lat: a.lat, lon: a.lon, stopId: a.stopId }, to: { name: b.name || 'END', lat: b.lat, lon: b.lon, stopId: b.stopId },
    startTime: iso(t0), endTime: iso(t0 + d * 1000), duration: d, distance: Math.round(m * 1.3),
    legGeometry: { points: encPoly([[a.lon, a.lat], [b.lon, b.lat]]), precision: 6 } };
}
// Dalles qui couvrent un cercle (une à neuf en pratique)
function tilesAround(I, p, radiusM) {
  const g = I.grid || 10, dLa = radiusM / 111e3, dLo = radiusM / (111e3 * Math.cos((p.lat * Math.PI) / 180)), out = [];
  for (let a = Math.floor((p.lat - dLa) * g); a <= Math.floor((p.lat + dLa) * g); a++)
    for (let b = Math.floor((p.lon - dLo) * g); b <= Math.floor((p.lon + dLo) * g); b++) { const k = a + '_' + b; if (I.tileSet.has(k)) out.push(k); }
  return out.slice(0, 25);
}
const inBox = (I, p, m) => !I.bbox || (p.lat > I.bbox[0] - m && p.lat < I.bbox[2] + m && p.lon > I.bbox[1] - m && p.lon < I.bbox[3] + m);
let CHAINP = null;
let ONLY = null; // trajet entre deux réseaux : calcul limité à une seule source à la fois (un seul moteur en mémoire)
let ACTIVE = null; // sources qui ont des courses le jour cherché (ex. horaire 2026 vs 2027)
async function nearStops(env, p, radiusM, max = 20) {
  const out = [];
  for (const I of await infos(env)) {
    if (!inBox(I, p, 0.05) || (ACTIVE && !ACTIVE.has(I.id))) continue;
    const E = ENG.get(I.id); if (E && E.X) { for (const x of engineNear(E, p, radiusM)) out.push({ I, g: x.g, k: x.s[5], s: x.s, d: x.d }); continue; } // arrêts lus dans le moteur
    for (const k of tilesAround(I, p, radiusM)) {
      const T = await tile(env, I, k); if (!T) continue;
      for (const [g, s] of Object.entries(T.s)) { const d = km(p, { lat: s[2], lon: s[3] }) * 1000; if (d <= radiusM) out.push({ I, g: +g, k, s, d }); }
    }
  }
  return out.sort((a, b) => a.d - b.d).slice(0, max);
}
async function parsePlace(env, s) {
  const m = /^(-?\d+(?:\.\d+)?),\s*(-?\d+(?:\.\d+)?)/.exec(s || '');
  if (m) return { lat: +m[1], lon: +m[2] };
  // « source|n°|dalle@lat,lon » : la position jointe corrige un arrêt dont le numéro a changé (index refait)
  const [s0, at] = String(s || '').split('@'), pm = at && /^(-?\d+(?:\.\d+)?),\s*(-?\d+(?:\.\d+)?)$/.exec(at), P = pm ? { lat: +pm[1], lon: +pm[2] } : null;
  s = s0;
  const [id, g, k] = String(s || '').split('|');
  if (k == null) return P;
  const I = await ensureFeed(env, id); if (!I) return P; /* v391 : la source de l'arrêt choisi porte le calcul */
  if (supersededToday(await infos(env), I)) return P; /* arrêt enregistré avec l'ancien horaire : on le retrouve par sa position dans l'horaire en vigueur (un seul moteur en mémoire) */
  const okS = (x) => x && x[0] && isFinite(+x[2]) && +x[2] !== 0; // moteur découpé : arrêt hors des régions chargées = ligne vide (position 0,0)
  let E = ENG.get(I.id), st = (E && E.X && E.X.s[+g]) || (await tile(env, I, k))?.s[g];
  if (!okS(st)) { // charge la région de l'arrêt (dalle « lat_lon » du numéro) puis relit
    const kk = /^(-?\d+)_(-?\d+)$/.exec(k || ''), G = I.grid || 20, c = P || (kk ? { lat: (+kk[1] + 0.5) / G, lon: (+kk[2] + 0.5) / G } : null);
    if (c) { await engineLoad(env, Date.now(), [c]); const ymd = localYmd(I.tz, Date.now()); if (I.rt && I.rt[ymd]) await rtData(env, I, ymd).catch(() => null); E = ENG.get(I.id); st = E && E.X && E.X.s[+g]; }
    if (!okS(st)) return P || (c && { lat: c.lat, lon: c.lon });
  }
  if (P && km(P, { lat: st[2], lon: st[3] }) > 0.3) return P; // numéro périmé : on cherche les arrêts autour de la position
  return { lat: st[2], lon: st[3], name: st[1], stopId: s, ref: { I, g: +g, k, s: st, d: 0 } };
}
// Arrêts à moins de 200 m, tous fichiers GTFS confondus (correspondances)
async function neighbors(env, I, g, s, budget) {
  const ck = I.id + I.v + '|' + g;
  if (mem.nb.has(ck)) return mem.nb.get(ck);
  // Budget de dalles par requête : la recherche de correspondances ne lit jamais trop de fichiers
  if (budget) { const p = { lat: s[2], lon: s[3] }, miss = (await infos(env)).reduce((n, J) => n + tilesAround(J, p, 200).filter((k) => !mem.tiles.has(fkey(J, 't', k))).length, 0);
    if (miss > budget.tiles) return []; budget.tiles -= miss; }
  return lru(mem.nb, ck, await nearStops(env, { lat: s[2], lon: s[3] }, 200, 30), 3000);
}
// Passages d'un arrêt (format 6 : fichier binaire par arrêt, 7 entiers par passage) — mémoire limitée par la taille
const DEP_BUDGET = typeof window !== 'undefined' ? 40e6 : 300e6, depMem = new Map(), depInflight = new Map(); let depTotal = 0;
const b64i32 = (b) => { if (typeof Buffer !== 'undefined' && typeof window === 'undefined') { const u = new Uint8Array(Buffer.from(b, 'base64')); return new Int32Array(u.buffer, 0, u.byteLength >> 2); }
  const bin = atob(b), u = new Uint8Array(bin.length); for (let i = 0; i < bin.length; i++) u[i] = bin.charCodeAt(i); return new Int32Array(u.buffer); };
async function depFile(env, I, key) {
  if (!key) return null;
  if (depMem.has(key)) { const v = depMem.get(key); depMem.delete(key); depMem.set(key, v); return v; }
  let p = depInflight.get(key);
  if (!p) { p = env.BUCKET.get(key).then(async (o) => { if (!o) return null; const u = await bytesOf(o); return new Int32Array(u.buffer, u.byteOffset, u.byteLength >> 2); }).finally(() => depInflight.delete(key)); depInflight.set(key, p); }
  const a = await p; if (!a) return null;
  if (!depMem.has(key)) { depMem.set(key, a); depTotal += a.byteLength; while (depTotal > DEP_BUDGET && depMem.size > 2) { const k0 = depMem.keys().next().value; depTotal -= depMem.get(k0).byteLength; depMem.delete(k0); } }
  return a;
}
async function stopDeps(env, I, g, T, k) {
  if (I.fmt >= 8) { // un seul fichier de départs par dalle, partagé par tous ses arrêts
    const o = T?.o?.[g]; if (!o) return null;
    const pk = await depFile(env, I, fkey(I, 'D', k)); return pk ? pk.subarray(o[0] * 7, (o[0] + o[1]) * 7) : null;
  }
  if (!(I.fmt >= 6)) { const l = T?.d?.[g]; if (!l) return null; const a = new Int32Array(l.length * 7); l.forEach((e, j) => { for (let c = 0; c < 7; c++) a[j * 7 + c] = e[c]; }); return a; }
  const key = fkey(I, 'd', g); if (!key) return null;
  if (depMem.has(key)) { const v = depMem.get(key); depMem.delete(key); depMem.set(key, v); return v; }
  let p = depInflight.get(key);
  if (!p) { p = env.BUCKET.get(key).then(async (o) => { if (!o) return null; if (I.fmt >= 7) { const u = await bytesOf(o); return new Int32Array(u.buffer, u.byteOffset, u.byteLength >> 2); } return b64i32(o.arrayBuffer ? await textOf(o) : JSON.stringify(await o.json())); }).finally(() => depInflight.delete(key)); depInflight.set(key, p); }
  const a = await p; if (!a) return null;
  if (!depMem.has(key)) { depMem.set(key, a); depTotal += a.byteLength; while (depTotal > DEP_BUDGET && depMem.size > 2) { const k0 = depMem.keys().next().value; depTotal -= depMem.get(k0).byteLength; depMem.delete(k0); } }
  return a;
}
// Départs d'un arrêt entre t0 et t1 (dalle + passages de l'arrêt + calendrier de 3 jours)
async function departures(env, ref, t0, t1, withLast = false) {
  if (ENG.get(ref.I.id)) { const e = await engineDeps(env, ref, t0, t1, withLast).catch(() => null); if (e) return e; } // moteur autonome
  const { I, g, k } = ref, T = I.tileSet.has(k) ? await getJson(env, fkey(I, 't', k), mem.tiles, 80) : null, out = []; // secours : vrai fichier de la zone
  if (!T) return out;
  const a = await stopDeps(env, I, g, T, k); if (!a || !a.length) return out;
  const n = a.length / 7, y = localYmd(I.tz, t0), b0 = dayBase(I.tz, y);
  // veille seulement tôt le matin (courses après minuit, heures > 24:00) ; lendemain seulement si la période dépasse minuit
  const days = [...(t0 - b0 < 6 * 3600e3 ? [addDays(y, -1)] : []), y, ...(t1 > dayBase(I.tz, addDays(y, 1)) ? [addDays(y, 1)] : [])];
  for (const ymd of days) {
    const base = dayBase(I.tz, ymd), bits = await dayBits(env, I, ymd); if (!bits) continue;
    const lo = (t0 - base) / 1000, hi = (t1 - base) / 1000;
    let L = 0, R = n; while (L < R) { const m = (L + R) >> 1; if (a[m * 7] < lo) L = m + 1; else R = m; } // recherche dichotomique
    for (let j = L; j < n; j++) {
      const o = j * 7; if (a[o] > hi) break;
      if ((withLast || !a[o + 6]) && on(bits, a[o + 3])) out.push({ ms: base + a[o] * 1000, e: [a[o], a[o + 1], a[o + 2], a[o + 3], a[o + 4], a[o + 5], a[o + 6]], ymd, T });
    }
  }
  return out.sort((a, b) => a.ms - b.ms);
}

// ---------- Endpoints ----------
const json = (d, s = 200, h = {}) => new Response(JSON.stringify(d), { status: s, headers: { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', ...h } });
const refKey = (r) => r.I.id + '|' + r.g;

// Comme les apps des CFF : s'il n'y a plus rien ce soir (ni dans les prochaines heures), les premiers trajets du lendemain
async function planCheck(env, q) {
  const r = await planAt(env, q);
  if (q.get('pageCursor') || q.get('arriveBy') === 'true') return r;
  const j = await r.clone().json().catch(() => null);
  if (!j || j.error || (j.itineraries || []).length) return r;
  const t = +new Date(q.get('time') || Date.now()), I = (await infos(env))[0], tz = I?.tz || 'Europe/Zurich';
  // Aucun horaire installé ne couvre cette date (ex. horaire 2026 après le changement d'horaire de décembre) : on le dit clairement
  const all = await infos(env), day = localYmd(tz, t);
  const covered = (await Promise.all(all.map(async (x) => (x.rt && x.rt[day]) || (await dayBits(env, x, day).catch(() => null))))).some(Boolean);
  if (all.length && !covered) { j.noData = { date: day, months: [...new Set(all.flatMap((x) => x.months || []))].sort() }; return json(j); }
  return json(j);
}
async function plan(env, q) {
  /* v497 : flux temps réel lancé tout de suite, en parallèle (voir rtStart) */
  if (!q.get('_sub')) { const ll = (v) => { const m = /(-?\d+\.\d+)\s*,\s*(-?\d+\.\d+)/.exec(String(v || '')); return m ? { lat: +m[1], lon: +m[2] } : null; };
    rtStart(env, [ll(q.get('fromPlace')), ll(q.get('toPlace'))]); }
  // Comme l'app CFF : toujours les 5 prochains trajets, quitte à chercher plus tard ou le lendemain
  if (!q.get('_sub') && CHAINP) await CHAINP.catch(() => {}); // calcul entre réseaux en cours (moteurs chargés un par un) : les autres recherches attendent
  if (q.get('arriveBy') === 'true') return planAt(env, q);
  const pc = q.get('pageCursor'); // page suivante : même recherche (créneaux successifs, lendemain compris) à partir de l'heure du curseur
  // affichage dès le 1er trajet trouvé ; les suivants arrivent ensuite (index.html)
  const WANT = +(q.get('want') || 1), T0 = Date.now(), t00 = pc && !isNaN(+new Date(pc)) ? +new Date(pc) : +new Date(q.get('time') || Date.now());
  let t = t00, first = null, its = [], dbg = [];
  for (let k = 0, kk = 0; k < 16 && kk < 60 && its.length < WANT && t < t00 + (q.get('_sub') ? 18 : 36) * 3600e3 && Date.now() - T0 < (q.get('_sub') ? 15e3 : 35e3); kk++) { /* v394 : sous-calcul borné */ // créneaux vides (nuit) : non comptés dans la limite
    // 3 créneaux calculés en même temps (t, t+40 min, t+80 min) : plusieurs trajets par appel au lieu d'un seul
    const run1 = async (tt) => { const q2 = new URLSearchParams(q); q2.delete('pageCursor'); q2.set('time', new Date(tt).toISOString()); q2.set('searchWindow', q.get('_sub') ? '43200' : '3600'); /* v392 : ne pas écraser l'horizon longue distance du sous-calcul */ // créneaux d'1 h (3 en parallèle) : 2× moins de départs à examiner par créneau
      return (await planAt(env, q2)).json().catch(() => null); };
    /* v394 : premier créneau d'abord, affiché dès trouvé (progressif) ; les créneaux
       +40/+80 min (parallèles bornés à 2) seulement s'il manque des trajets.
       Avant : 3 calculs complets en parallèle même quand le 1er donnait déjà la liste
       (local Genève : 27 trajets calculés pour 5 affichés, CPU téléphone partagé). */
    const ST = 40 * 60e3, j = await run1(t);
    if (!j || j.error) return json(j || { error: 'erreur' });
    if ((j.itineraries || []).length && env.onProgress && !q.get('_sub')) { try { env.onProgress(j.itineraries); } catch {} }
    const disjoint = j.debug && j.debug.oF && j.debug.dF && !String(j.debug.dF).split(',').some((x) => x && String(j.debug.oF).split(',').includes(x));
    const js = [j, ...((q.get('_sub') || disjoint || (j.itineraries || []).length >= Math.max(WANT, 5)) ? [] : await Promise.all([t + ST, t + 2 * ST].map(run1)))];
    if (!j || j.error) return json(j || { error: 'erreur' });
    first ||= j; if (j.debug) dbg.push(j.debug);
    // un créneau suivant n'est gardé que s'il touche le précédent (aucun départ sauté entre les deux)
    let got = [...(j.itineraries || [])];
    for (let w = 1; w < js.length; w++) { const lastS = Math.max(0, ...got.map((x) => +new Date(x.legs.find((l) => l.mode !== 'WALK')?.scheduledStartTime || x.startTime)));
      if (!js[w] || js[w].error) break; got.push(...(js[w].itineraries || [])); } // créneaux suivants toujours gardés (avant : jetés s'ils ne touchaient pas le précédent → 14:34 manquant)
    const fresh = got.filter((x, i) => got.findIndex((y) => y.startTime === x.startTime && y.endTime === x.endTime) === i && !its.some((y) => y.startTime === x.startTime && y.endTime === x.endTime))
      .sort((x, y) => new Date(x.startTime) - new Date(y.startTime));
    its.push(...fresh);
    if (fresh.length && env.onProgress && !q.get('_sub')) { try { env.onProgress([...its].sort((x, y) => new Date(x.startTime) - new Date(y.startTime))); } catch {} } /* v394 : liste complétée affichée au fil de l'eau */
    if (fresh.length || (j.debug && !j.debug.skip)) k++;
    if (fresh.length) { const ft = fresh.at(-1).legs.find((l) => l.mode !== 'WALK'); t = +new Date(ft.scheduledStartTime || ft.startTime) + 60e3; }
    else { const dg = j.debug || {}; t = dg.nextDep && dg.nextDep > t ? dg.nextDep - 60e3 : !dg.skip ? t + 3600e3 : t + 2 * 3600e3; } // créneau vide : on repart du prochain départ réel (sans sauter les départs des 2 h suivantes) // créneau vide : on repart du prochain départ réel // rien dans ce créneau : +2 h, ou +6 h si aucune course n'arrive à destination dans les 6 h (nuit)
  }
  const fid = (v) => { const m = /^([^|@,]+)\|/.exec(String(v || '')); return m ? m[1] : null; }, otherFeed = (v) => { const id = fid(v); return id && !String(first.debug?.eng || '').split(',').includes(id); };
  // réseaux combinés seulement si l'arrêt de départ ou d'arrivée appartient à une source qui n'est pas celle du moteur chargé (sinon : calcul normal, rien de plus)
  if (!its.length && !ONLY && !q.get('par') && !q.get('_sub') && first.debug && (!first.debug.dests || !first.debug.origins || !String(first.debug.dF || '').split(',').some((x) => x && String(first.debug.oF || '').split(',').includes(x))) && /* aussi : arrêts d'arrivée trouvés seulement dans une autre source que le départ (ex. Suisse → SNCF) */ (otherFeed(q.get('toPlace')) || otherFeed(q.get('fromPlace')) || (first.from && first.to && isFinite(first.from.lat) && isFinite(first.to.lat) && km(first.from, first.to) > 50))) { /* ou trajet de plus de 50 km sans arrêt trouvé (autre pays) */ first.debug.chain = 'essai'; let done; CHAINP = new Promise((r) => (done = r)); try { const ch = await planChain(env, q, first, t00); if (ch) return json(ch); } catch (e) { first.debug.chainErr = String(e && e.message || e); } finally { ONLY = null; CHAINP = null; done(); } }
  // trajet « dominé » retiré : un autre part plus tard et arrive aussi tôt (ex. 14:04→17:23 quand 14:34→17:23 existe)
  if (!q.get('_keepdom')) { const S = (x) => +new Date(x.startTime), E = (x) => +new Date(x.endTime);
    its = its.filter((x) => !its.some((y) => y !== x && S(y) >= S(x) && E(y) <= E(x) && (S(y) > S(x) || E(y) < E(x)))); }
  try { for (const x of its.slice(0, Math.max(WANT, 5))) await nearerAlight(env, x); } catch {} /* v394 : seulement les trajets affichés */
  if (!its.length) return planOld(env, q, first);
  const tz = (await infos(env))[0]?.tz || 'Europe/Zurich', d0 = localYmd(tz, t00);
  its.sort((a, b) => new Date(a.startTime) - new Date(b.startTime));
  for (const x of its) if (localYmd(tz, +new Date(x.startTime)) !== d0) x.nextDay = true;
  first.itineraries = its.slice(0, Math.max(WANT, its.length));
  if (its.every((x) => x.nextDay)) first.nextDay = true;
  const last = first.itineraries.at(-1); first.nextPageCursor = iso(+new Date(last.legs.find((l) => l.mode !== 'WALK').scheduledStartTime) + 60e3);
  return json(first);
}
// Trajet entre deux réseaux (ex. Suisse → Eurostar) : deux calculs l'un après l'autre, un seul moteur en mémoire à la fois.
// Gare de passage = arrêt de la source d'arrivée le plus proche du départ ET proche (≤ 5 km) d'un arrêt de la source de départ.
async function planChain(env, q, first, t00) {
  const why = first.debug.chainWhy = [], at = (v) => { const m = /@?(-?\d+\.\d+),\s*(-?\d+\.\d+)\s*$/.exec(String(v || '')); return m ? { lat: +m[1], lon: +m[2] } : null; };
  const A = first.from && isFinite(first.from.lat) ? first.from : at(q.get('fromPlace')), B = first.to && isFinite(first.to.lat) ? first.to : at(q.get('toPlace'));
  if (!A || !B) { why.push('position inconnue ' + (A ? '' : 'départ ') + (B ? '' : 'arrivée')); return null; }
  const idOf0 = (v) => { const m = /^([^|@,]+)\|/.exec(String(v || '')); return m ? m[1] : null; };
  await Promise.all([ensureFeed(env, idOf0(q.get('fromPlace'))), ensureFeed(env, idOf0(q.get('toPlace')))]); /* v391 : moteurs départ et arrivée, même hors pays des parcours sauvegardés */
  /* v392 : réseaux intermédiaires du couloir. Sur l'iPhone, seule la source des
     parcours sauvegardés (CH) + celle de l'arrêt choisi sont dans la liste :
     chaînes:1, CH→LU direct impossible (pas de passage), CH→FR seul pour Berlin
     (pas de trajet final depuis Saint-Louis). La simulation v391 chargeait toutes
     les sources, d'où l'écart. On charge les meta des sources dont la zone touche
     le couloir départ→arrivée (pub/search.json, déjà lu par la recherche). */
  const extraBefore = new Set(EXTRA_FEEDS); /* v394 : sources du couloir retirées après la chaîne (sinon tous les calculs locaux suivants balayent 17 sources) */
  const cleanupExtra = () => { for (const id of [...EXTRA_FEEDS]) if (!extraBefore.has(id) && id !== idOf0(q.get('fromPlace')) && id !== idOf0(q.get('toPlace'))) EXTRA_FEEDS.delete(id); };
  try { const so = await env.BUCKET.get('pub/search.json'), list = so ? await (async () => { try { let u = new Uint8Array(await so.arrayBuffer());
      if (u[0] === 0x1f && u[1] === 0x8b) u = await unbr(u, 'gzip'); else if (u[0] !== 0x5b && u[0] !== 0x7b) u = await unbr(u, 'br'); /* v415 : liste en Brotli 11, ancien clair/gzip lu aussi */
      return JSON.parse(new TextDecoder().decode(u)); } catch { return []; } })() : []; /* v394 : liste complète servie par index.html (le groupé pays ne contient que CH) */
    const la0 = Math.min(A.lat, B.lat) - 2, la1 = Math.max(A.lat, B.lat) + 2, lo0 = Math.min(A.lon, B.lon) - 3, lo1 = Math.max(A.lon, B.lon) + 3;
    const corridor = (Array.isArray(list) ? list : []).filter((x) => x && x.id && Array.isArray(x.bbox) && x.bbox[2] >= la0 && x.bbox[0] <= la1 && x.bbox[3] >= lo0 && x.bbox[1] <= lo1).map((x) => x.id);
    await Promise.all([...new Set(corridor)].map((id) => ensureFeed(env, id))); } catch {}
  const all = await infos(env), y = (x) => localYmd(x.tz, t00), live = all.filter((x) => !all.some((o) => o !== x && feedFam(o) === feedFam(x) && o.rt && x.rt && Math.min(...Object.keys(o.rt).map(Number)) <= y(x) && Math.min(...Object.keys(o.rt).map(Number)) > Math.min(...Object.keys(x.rt).map(Number))));
  const idOf = (v) => { const m = /^([^|@,]+)\|/.exec(String(v || '')); return m ? m[1] : null; }, oId = idOf(q.get('fromPlace')), dId = idOf(q.get('toPlace'));
  // source de l'arrêt choisi d'abord (ex. arrêt Eurostar), puis les sources dont la zone contient le point
  // la plus petite zone d'abord (réseau local avant les réseaux européens) ; la source de l'arrêt d'arrivée n'est jamais prise pour le départ
  const area = (x) => (x.bbox ? (x.bbox[2] - x.bbox[0]) * (x.bbox[3] - x.bbox[1]) : 1e9), byArea = (a, b) => area(a) - area(b);
  /* v392 : zones publiées très larges (DE, SE, DK, NO couvrent Genève sur le papier) :
     départ = source configurée/sauvegardée contenant le point, arrivée = source de
     l'arrêt choisi d'abord ; sinon les chaînes partaient d'Eurostar/NL/SE et visaient
     NO/DK, 25 chaînes absurdes avant la bonne (capture Berlin 07 h 33). */
  const FD = [...live.filter((x) => x.id === dId), ...live.filter((x) => x.id !== dId && !['SE','DK','NO','FI','IE','BY','LT','LV'].includes(x.country) && inBox(x, B, 0.05) && (area(x) < 300 || (x.stops || 0) > 50000)) /* v394 : pas de finale scandinave/balte pour Berlin (NO essayé : moteur énorme, aucun passage) */ /* v392 : DE (bbox fausse immense, 250 467 arrêts) doit pouvoir finir Berlin-Spandau, la SNCF n'y a aucune course ce jour */.sort(byArea)].slice(0, 4);
  const cfgIds = new Set((await config(env)).filter((f) => f.kind === 'static').map((f) => f.id));
  let FO = live.filter((x) => (oId ? x.id === oId : cfgIds.has(x.id) && inBox(x, A, 0.05)) && !FD.includes(x)).sort(byArea);
  if (!FO.length) FO = live.filter((x) => inBox(x, A, 0.05) && !FD.includes(x)).sort(byArea).slice(0, 2);
  { const cf = (await config(env)).filter((f) => f.kind === 'static'), inCfg = dId && cf.some((f) => f.id === dId), mi = dId && (await info(env, dId));
    why.push('sources:' + all.length + '/' + cf.length + ' · arrêt:' + (dId || 'point') + (dId ? (inCfg ? '' : ' (absente de la liste)') + (mi ? '' : ' (index absent)') + (mi && !mi.rt ? ' (sans moteur)' : '') : '')); }
  why.push('départ:' + FO.map((x) => x.id).join('+'), 'arrivée:' + (FD.map((x) => x.id + (x.rt && (x.rt[y(x)] || x.rt[addDays(y(x), 1)]) ? '' : '(pas de moteur ce jour)')).join('+') || 'aucune source'));
  /* v394 : réutilisation des sous-calculs. Exact (même heure) ou chaîne finale
     déjà trouvée encore attrapable (arrivée à la gare de passage plus tard mais
     avant son départ -10 min) : les départs locaux suivants ne recalculent pas
     le trajet longue distance. */
  const subCache = new Map(), subList = [];
  const firstDep = (r) => { const l = r && r.legs.find((x) => x.mode !== 'WALK'); return l ? +new Date(l.startTime) : 0; };
  const sub = async (from, to, tt, only) => { const sk = only + '|' + from + '>' + to + '@' + tt; if (subCache.has(sk)) return subCache.get(sk);
    const pre = only + '|' + from + '>' + to;
    for (const e of subList) if (e.pre === pre && e.r && tt >= e.tt && tt <= firstDep(e.r) - 10 * 60e3 && tt - e.tt < 6 * 3600e3) { subCache.set(sk, e.r); return e.r; }
    const r = await sub0(from, to, tt, only, 1); subCache.set(sk, r); subList.push({ pre, tt, r }); return r; };
  const subMany = async (from, to, tt, only, want) => sub0(from, to, tt, only, want, true);
  const sub0 = async (from, to, tt, only, want = 1, many = false) => { ONLY = only; const q2 = new URLSearchParams(q); q2.delete('pageCursor'); q2.set('fromPlace', from); q2.set('toPlace', to); q2.set('time', new Date(tt).toISOString()); q2.set('want', String(want)); q2.set('numItineraries', String(Math.max(1, want))); /* v394 : un seul trajet final calculé, pas 6 */ q2.set('_sub', '1'); q2.set('searchWindow', '43200'); /* v392 : trajet final longue distance */ q2.delete('par'); if (many) q2.set('_keepdom', '1'); /* v394 : variantes locales toutes gardées */
    const j = await (await plan(env, q2)).json().catch(() => null); const its = (j && j.itineraries) || []; return many ? its : (its[0] || null); };
  const T0 = Date.now(), gwCache = new Map();
  const emit = (its) => { if (env.onProgress && its && its.length) { try { env.onProgress(dedupLoops(its)); } catch {} } }; /* v495 : chaîne assemblée aussi sans boucle (Basel Bad Bf) */
  /* v394 : qualité d'une chaîne. Mauvaise = attente énorme, marche finale longue
     ou durée sans rapport avec la distance (Genève→Berlin via Saint-Louis :
     38 h, attente 18 h, marche finale 12 km). On essaie alors une autre gare /
     une autre source finale, borné, au lieu d'accepter la première venue. */
  const badChain = (it) => { if (!it) return true; const L = it.legs.filter((l) => l.mode !== 'WALK');
    let mw = 0; for (let i = 1; i < L.length; i++) mw = Math.max(mw, (+new Date(L[i].startTime) - +new Date(L[i - 1].endTime)) / 60e3);
    const last = it.legs.at(-1), fw = last && last.mode === 'WALK' ? (last.distance || 0) : 0;
    return mw > 240 || fw > 2500 || it.duration > km(A, B) / 45 * 3600 + 6 * 3600; };
  // passage d'une source à la suivante : gares de passage distinctes (localités séparées), gares ferroviaires d'abord
  const hopAll = async (fP, fN, cur, t) => { const out = [];
    let gws = gwCache.get(fP.id + '>' + fN.id + '@' + cur.lat.toFixed(2) + ',' + cur.lon.toFixed(2));
    if (!gws) { ONLY = fN.id; await engineLoad(env, t, [cur]); const E = ENG.get(fN.id); if (!E || !E.X) { why.push(fN.id + ' : moteur non chargé ' + (ENGERR || '')); return out; }
      /* v394 : vivier borné sans construire un objet par arrêt (DE : 505 932 arrêts),
         détour minimal moins bonus gare, 24 candidates au lieu de 40. */
      const cand = [], dB = km(cur, B);
      for (const st of E.X.s) { const la = +st[2], lo = +st[3]; if (!isFinite(la) || !la) continue;
        const p = { name: st[1], lat: la, lon: lo }; if (!inBox(fP, p, 0.05)) continue;
        if (!(km(p, B) < dB * 0.92 || km(cur, p) > 60)) continue; /* v392 : progression réelle */
        p._sc = km(cur, p) + km(p, B) - (/\b(hbf|gare|bahnhof|sbb|station|centrale?|hauptbahnhof)\b/i.test(p.name || '') ? 15 : 0);
        cand.push(p); }
      cand.sort((x, y) => x._sc - y._sc); gws = cand.slice(0, 24);
      gwCache.set(fP.id + '>' + fN.id + '@' + cur.lat.toFixed(2) + ',' + cur.lon.toFixed(2), gws); }
    for (const gw of gws) { if (out.length >= 3 || Date.now() - T0 > 90e3) break; /* v394 : 3 gares de passage au plus, localités distinctes */
      if (out.some((o) => km(o.gw, gw) < 20)) continue; /* v394 : localités vraiment distinctes (Bâle/Saint-Louis = même finale) */
      ONLY = fP.id; ACTIVE = new Set([fP.id]); await engineLoad(env, t, [cur, gw]); const near = (await nearStops(env, gw, 5000, 1))[0]; /* v394 : ACTIVE périmé (source précédente) filtrait tous les arrêts de passage */ if (!near) continue;
      const via = { name: near.s[1], lat: +near.s[2], lon: +near.s[3] }, a = km(cur, via) < 0.05 ? null : await sub(`${cur.lat},${cur.lon}`, `${via.lat},${via.lon}`, t, fP.id);
      if (km(cur, via) >= 0.05 && !a) { why.push(fP.id.slice(0,14)+'>'+fN.id.slice(0,14)+' via '+gw.name+' : sous-trajet absent'); continue; }
      const tA = a ? +new Date(a.endTime) : t, w = km(via, gw) > 0.05 ? walkLeg(via, gw, tA) : null;
      out.push({ legs: [...(a ? a.legs : []), ...(w ? [w] : [])], gw, t: (w ? +new Date(w.endTime) : tA) + 10 * 60e3 }); } // 10 min de marge à chaque gare de passage
    return out; };
  const tryChain = async (seq, tStart = t00) => {
    const rec = async (i, cur, t, legs) => {
      if (i + 1 >= seq.length) {
        if (km(cur, B) < 0.5) { const L = [...legs]; if (km(cur, B) > 0.03) L.push(walkLeg(cur, B, t - 10 * 60e3)); if (!L.length) return null;
          return { duration: Math.round((new Date(L.at(-1).endTime) - new Date(L[0].startTime)) / 1000), startTime: L[0].startTime, endTime: L.at(-1).endTime, transfers: L.filter((l) => l.mode !== 'WALK').length - 1, legs: L, chain: seq.map((x) => x.id), via: cur.name, _gw: { lat: cur.lat, lon: cur.lon, name: cur.name }, _finalT: t }; }
        const b = await sub(`${cur.lat},${cur.lon}`, `${B.lat},${B.lon}`, t, seq.at(-1).id);
        if (!b) { why.push(seq.map((x) => x.id.slice(0, 14)).join('>') + ' : pas de trajet final depuis ' + cur.name); return null; }
        const L = [...legs, ...b.legs.filter((l, j) => !(j === 0 && l.mode === 'WALK' && l.distance < 60))];
        return { duration: Math.round((new Date(L.at(-1).endTime) - new Date(L[0].startTime)) / 1000), startTime: L[0].startTime, endTime: L.at(-1).endTime, transfers: L.filter((l) => l.mode !== 'WALK').length - 1, legs: L, chain: seq.map((x) => x.id), via: cur.name }; }
      const opts = await hopAll(seq[i], seq[i + 1], cur, t);
      if (!opts.length) { why.push(seq.map((x) => x.id.slice(0, 14)).join('>') + ' : pas de passage ' + (i + 1)); return null; }
      let best = null;
      for (const h of opts.slice(0, 2)) { if (Date.now() - T0 > 90e3) break; /* v394 : 2 gares évaluées au plus par passage */ const r = await rec(i + 1, h.gw, h.t, [...legs, ...h.legs]);
        if (r) emit([r]); /* v394 : premier trajet affiché dès la première gare, remplacé ensuite si une meilleure chaîne suit */
        if (r && !badChain(r)) return r; /* v394 : bonne chaîne, arrêt anticipé */
        if (r && (!best || +new Date(r.endTime) < +new Date(best.endTime))) best = r; }
      return best; };
    return rec(0, A, tStart, []); };
  // Chaînes de moteurs à travers l'Europe : graphe des sources dont les zones se touchent, chemins les plus courts d'abord (jusqu'à 6 réseaux)
  const touch = (x, y) => !x.bbox || !y.bbox || !(x.bbox[2] < y.bbox[0] - 0.05 || y.bbox[2] < x.bbox[0] - 0.05 || x.bbox[3] < y.bbox[1] - 0.05 || y.bbox[3] < x.bbox[1] - 0.05);
  const seqs = [], goal = new Set(FD.map((x) => x.id)), Q = FO.map((x) => [x]);
  for (let it = 0, qi = 0; qi < Q.length && seqs.length < 25 && it < 20000; it++) { const path = Q[qi++], last = path.at(-1); /* v384 : curseur au lieu de shift() O(n) */
    if (path.length > 1 && goal.has(last.id)) { seqs.push(path); continue; } if (path.length >= 6) continue;
    for (const n of live) if (!path.includes(n) && touch(last, n) && (goal.has(n.id) || !['SE','DK','NO','BY','LT','LV','FI','IE'].includes(n.country) || n.country === (FD[0] && FD[0].country)) /* v392 : pas d'intermédiaire scandinave/balte pour Berlin/Luxembourg */ && !(FO.includes(n) && path.length > 0 && !goal.has(n))) Q.push([...path, n]); }
  /* v394 : à longueur égale, la chaîne dont les moteurs à télécharger sont les
     plus légers d'abord (FR ~0,4 Mo, NL ~5 Mo, DE ~37 Mo mesurés sur R2) :
     premier trajet vite, sans imposer le plus gros moteur d'emblée. */
  const packBytes = (x) => { try { const h = x.rt && x.rt[y(x)]; if (!h || typeof h !== 'string') return 1e9;
      const [HF, ks] = h.split('@'), P = x.rtPacks && x.rtPacks[HF]; if (!P) return 1e9;
      return (P.b?.[1] || 0) + (P.g?.[1] || 0) + (P.w?.[+ks]?.[1] || 0) + (P.c?.[1] || 0); } catch { return 1e9; } };
  seqs.sort((a, b) => (a.length - b.length) || (a.slice(1).reduce((t, x) => t + packBytes(x), 0) - b.slice(1).reduce((t, x) => t + packBytes(x), 0)));
  if (seqs.length > 2) { const [f0, ...rest] = seqs; rest.sort((a, b) => (a.length - b.length) || ((b.at(-1).stops || 0) - (a.at(-1).stops || 0))); seqs.splice(0, seqs.length, f0, ...rest); } /* v394 : ensuite la source finale la plus complète (DE 505 932 arrêts avant NL) */
  why.push('chaînes:' + seqs.length);
  /* v394 : évaluation bornée — première chaîne affichée dès trouvée, autres
     sources finales essayées seulement si elle est mauvaise (max 3 finales,
     6 chaînes, budget temps), arrêt dès qu'une bonne chaîne est trouvée. */
  let best = null, bestSeq = null; const finalsTried = new Set(); let seqTried = 0;
  for (const seq of seqs) { if (Date.now() - T0 > 90e3) { why.push('temps dépassé'); break; }
    if (best && !badChain(best)) break;
    if (seqTried >= 6 || (best && finalsTried.size >= 3 && finalsTried.has(seq.at(-1).id))) continue;
    if (best && finalsTried.has(seq.at(-1).id) && seq.length > bestSeq.length) continue;
    seqTried++; finalsTried.add(seq.at(-1).id);
    const it = await tryChain(seq); if (!it) continue;
    if (!best || +new Date(it.endTime) < +new Date(best.endTime)) { best = it; bestSeq = seq; emit([best]); } }
  if (best) {
    const seq = bestSeq, it = best;
    const out = [it]; const dep = (x) => +new Date((x.legs.find((l) => l.mode !== 'WALK') || x.legs[0]).startTime);
    /* v394 : départs locaux différents, même chaîne finale réutilisée telle
       quelle (même arrivée) : un seul sous-calcul local multi-départs vers la
       gare d'ancrage (premier long trajet), aucun recalcul longue distance. */
    try { const L = it.legs, ai = L.findIndex((l) => l.mode !== 'WALK' && (l.duration || 0) >= 2700);
      if (ai > 0 && seq.length > 1) { const anchor = L[ai], aDep = +new Date(anchor.startTime);
        const locals = await subMany(`${A.lat},${A.lon}`, `${anchor.from.lat},${anchor.from.lon}`, t00, seq[0].id, 6);
        for (const loc of locals) { if (out.length >= 5) break;
          if (+new Date(loc.endTime) > aDep - 10 * 60e3) continue;
          const legs = [...loc.legs, ...L.slice(ai)];
          const v = { duration: Math.round((new Date(legs.at(-1).endTime) - new Date(legs[0].startTime)) / 1000), startTime: legs[0].startTime, endTime: legs.at(-1).endTime, transfers: legs.filter((l) => l.mode !== 'WALK').length - 1, legs, chain: it.chain, via: it.via };
          if (!out.some((y2) => y2.startTime === v.startTime && y2.endTime === v.endTime)) out.push(v); }
        if (out.length > 1) emit([...out].sort((a, b) => dep(a) - dep(b))); } } catch {}
    /* v394 : trajets suivants = final suivant depuis la même gare de passage
       (un seul sous-calcul final) + variantes locales qui l'attrapent, au lieu
       de refaire toute la chaîne depuis le départ local. */
    let anchorDep = (() => { const l = it.legs.find((x) => x.mode !== 'WALK' && (x.duration || 0) >= 2700); return l ? +new Date(l.startTime) : dep(it); })();
    for (let iter = 0; out.length < 5 && iter < 3 && Date.now() - T0 < 90e3; iter++) {
      if (seq.length !== 2 || !it._gw) { const nx = await tryChain(seq, dep(out.at(-1)) + 60e3); if (!nx || out.some((y2) => y2.startTime === nx.startTime && y2.endTime === nx.endTime)) break; out.push(nx); emit([...out].sort((a, b) => dep(a) - dep(b))); continue; }
      const fin = await sub(`${it._gw.lat},${it._gw.lon}`, `${B.lat},${B.lon}`, anchorDep + 60e3, seq.at(-1).id);
      if (!fin) break;
      const fDep = firstDep(fin); if (!(fDep > anchorDep)) break; anchorDep = fDep;
      const fLegs = fin.legs.filter((l, j) => !(j === 0 && l.mode === 'WALK' && l.distance < 60));
      const anchor = fLegs.find((l) => l.mode !== 'WALK' && (l.duration || 0) >= 2700) || fLegs.find((l) => l.mode !== 'WALK');
      const locals = anchor ? await subMany(`${A.lat},${A.lon}`, `${anchor.from.lat},${anchor.from.lon}`, t00, seq[0].id, 6) : [];
      let added = 0;
      for (const loc of locals) { if (out.length >= 5) break;
        if (+new Date(loc.endTime) > fDep - 10 * 60e3) continue;
        const legs = [...loc.legs, ...fLegs];
        const v = { duration: Math.round((new Date(legs.at(-1).endTime) - new Date(legs[0].startTime)) / 1000), startTime: legs[0].startTime, endTime: legs.at(-1).endTime, transfers: legs.filter((l) => l.mode !== 'WALK').length - 1, legs, chain: it.chain, via: it.via };
        if (!out.some((y2) => y2.startTime === v.startTime && y2.endTime === v.endTime)) { out.push(v); added++; } }
      if (!added) break;
      emit([...out].sort((a, b) => dep(a) - dep(b))); }
    out.sort((a, b) => dep(a) - dep(b));
    cleanupExtra();
    return { ...first, itineraries: dedupLoops(out), nextPageCursor: iso(Math.max(...out.map(dep)) + 60e3), debug: { ...first.debug, chain: it.chain.join(' → ') } }; }
  cleanupExtra();
  return null;
}
async function planOld(env, q, j) {
  // aucun trajet sur 36 h : message « pas d'horaire » si aucune source ne couvre la date
  const t = +new Date(q.get('time') || Date.now()), all = await infos(env), tz = all[0]?.tz || 'Europe/Zurich', day = localYmd(tz, t);
  const covered = (await Promise.all(all.map(async (x) => (x.rt && x.rt[day]) || (await dayBits(env, x, day).catch(() => null))))).some(Boolean);
  if (all.length && !covered) j.noData = { date: day, months: [...new Set(all.flatMap((x) => x.months || []))].sort() };
  return json(j);
}
async function planAt(env, q) {
  const T0 = Date.now(); // durée maximale du calcul : on s'arrête toujours avec ce qui a été trouvé
  const t0 = +new Date(q.get('pageCursor') || q.get('time') || Date.now());
  const relaxWalk = !!q.get('pageCursor') || Math.abs(t0 - Date.now()) < 180e3; // maintenant : départs inattrapables à pied inclus, affichés en grisé sans trou (ex. 20 à 08:13, marche 10 min depuis 08:03)
  // moteur autonome chargé d'abord, seulement pour le pays/la région du trajet (coordonnées lues dans la demande)
  { const ll = (s) => { const m = /(-?\d+\.\d+)\s*,\s*(-?\d+\.\d+)/.exec(String(s || '')); return m ? { lat: +m[1], lon: +m[2] } : null; };
    const pts = [ll(q.get('fromPlace')), ll(q.get('toPlace'))].filter(Boolean); await engineLoad(env, t0, pts.length ? pts : null); }
  const from = await parsePlace(env, q.get('fromPlace')), to = await parsePlace(env, q.get('toPlace'));
  await engineLoad(env, t0, [from, to]); // (si la demande ne donnait que des identifiants d'arrêts)
  if (!from || !to) return json({ error: 'lieu inconnu' }, 400);
  const n = Math.min(+q.get('numItineraries') || 6, 12), win = Math.min(+q.get('searchWindow') || 5400, q.get('_sub') ? 43200 : 7200) * 1000; /* v392 : horizon longue distance en sous-calcul de chaîne */
  const preMax = +q.get('maxPreTransitTime') || 900, postMax = q.get('maxPostTransitTime') != null ? +q.get('maxPostTransitTime') : 900;
  const strip = ({ ref, ...p }) => p;
  const res = { from: strip(from), to: strip(to), itineraries: [], direct: [] };
  const directM = km(from, to) * 1000;
  if ((q.get('directModes') || 'WALK').includes('WALK') && walkSec(directM) <= (+q.get('maxDirectTime') || 3600)) {
    const w = walkLeg(from, to, t0);
    res.direct.push({ duration: w.duration, startTime: w.startTime, endTime: w.endTime, transfers: 0, legs: [w] });
  }
  if (q.get('transitModes') === '' || directM < 50) return json(res);

  { const all = await infos(env), tz = all[0]?.tz || 'Europe/Zurich', d0 = localYmd(tz, t0), d1 = addDays(d0, 1);
    const ok = await Promise.all(all.map(async (x) => (x.rt && (x.rt[d0] || x.rt[d1])) || (await dayBits(env, x, d0).catch(() => null)) || (await dayBits(env, x, d1).catch(() => null))));
    ACTIVE = new Set(oneFeedPerDay(all.filter((x, i) => ok[i]), (x) => (x.rt && x.rt[d0] ? d0 : d1)).map((x) => x.id)); if (!ACTIVE.size) ACTIVE = null; if (ONLY) ACTIVE = new Set([ONLY]); }
  if (from.ref && ACTIVE && !ACTIVE.has(from.ref.I.id)) delete from.ref; // arrêt d'un horaire inactif : on prend l'arrêt équivalent de l'horaire actif
  if (to.ref && ACTIVE && !ACTIVE.has(to.ref.I.id)) delete to.ref;
  const NR = [250, 500, 750, 1000].includes(+q.get('nearR')) ? +q.get('nearR') : 500; // rayon des arrêts proches : ~700 m (départ et arrivée)
  const radius = (p, maxS) => (p.ref ? 250 : NR); // distance choisie (Paramètres) // au moins ~700 m, jusqu'à la marche permise (15 min → 900 m, ex. Métropole pour Bel-Air)
  let origins = await nearStops(env, from, radius(from, preMax), 40); // 40 quais : un gros arrêt (beaucoup de quais) ne cache plus les arrêts voisins
  // depuis une position : tous les arrêts dans le rayon choisi (Paramètres) ; l'app garde ensuite, pour une même ligne et direction, seulement l'arrêt le plus proche
  if (!from.ref) origins = origins.filter((o, i) => i === 0 || o.d <= NR);
  if (from.ref && !origins.some((o) => refKey(o) === refKey(from.ref))) origins.unshift(from.ref);
  const dests = new Map();
  for (const d of await nearStops(env, to, postMax === 0 ? 30 : (q.get('_sub') && directM > 50000 ? 20000 : NR), 80)) /* v392 : arrivée longue distance = gare de la ville (Berlin Hbf pour Spandau, aucune course SNCF à Spandau ce jour) */ dests.set(refKey(d), d); // 80 quais : en centre-ville (Bel-Air, Rive…) les arrêts voisins ne sont plus coupés
  if (to.ref) dests.set(refKey(to.ref), to.ref);
  const dbg = res.debug = { origins: origins.length, dests: dests.size, oF: [...new Set(origins.map((o) => o.I.id))].join(','), dF: [...new Set([...dests.values()].map((d) => d.I.id))].join(','), eng: [...ENG.keys()].join(',') || 'aucun', ...(ENGERR ? { engErr: ENGERR } : {}) }; // diagnostic affiché si aucun trajet
  if (!origins.length || !dests.size) return json(res);
  /* v394 : départ et arrivée dans des sources sans aucun arrêt commun, à plus de
     30 km : le calcul classique (départs des deux bouts, pôles, courses) ne peut
     rien trouver, la chaîne multi-réseaux prend le relais. Avant : ~10 s de calcul
     futile par créneau sur Genève→Berlin (t1 mesuré), ×3 créneaux. */
  if (directM > 30000 && !origins.some((o) => [...dests.values()].some((d) => d.I === o.I))) { dbg.skip = 'sources disjointes longue distance'; return json(res); }

  // Moteur rapide (horaire compact du jour en mémoire) : trajets en quelques dizaines de millisecondes ; sinon calcul classique ci-dessous
  try { const its = await fastPlan(env, from, to, origins, dests, t0, win, n, dbg, relaxWalk); if (its && its.length) { res.itineraries = dedupLoops(its); dbg.fast = true;
    const last = its.at(-1); res.nextPageCursor = iso(+new Date(last.legs.find((l) => l.mode !== 'WALK').scheduledStartTime) + 60e3); return json(res); } }
  catch (e) { dbg.fastErr = String(e && e.message || e); }

  // Courses qui passent par un arrêt d'arrivée (lu dans les dalles d'arrivée : aucun paquet de courses à charger)
  const horizon = t0 + win + 3.5 * 3600e3, reach = new Map();
  const destArr = [...dests.values()], destDeps = await pmap(destArr, (d) => departures(env, d, t0, horizon, true));
  for (const [di_, d] of destArr.entries())
    for (const x of destDeps[di_]) {
      const k = d.I.id + '|' + x.e[1] + '|' + x.ymd, cur = reach.get(k), sc = x.ms + walkSec(d.d) * 1000;
      if (!cur || sc < cur.sc) reach.set(k, { pos: x.e[2], d, sc });
    }
  // Trajets directs : une course de départ qui figure aussi dans les arrivées, plus loin sur son parcours
  const cands = [];
  const oDeps = await pmap(origins, (o) => { const walk = o.d ? walkSec(o.d) * 1000 : 0; return departures(env, o, t0 + (relaxWalk ? 0 : walk), t0 + walk + win); });
  origins.forEach((o, i) => { for (const dep of oDeps[i]) cands.push({ o, dep }); });
  dbg.oDeps = cands.length; // départs depuis le point de départ dans le créneau
  cands.sort((a, b) => a.dep.ms - b.dep.ms);
  const seen = new Set();
  for (const c of cands) {
    if (res.itineraries.length >= n) break;
    const { o, dep } = c, [, ti, pos] = dep.e, key = o.I.id + '|' + ti + '|' + dep.ymd;
    const r = reach.get(key);
    if (!r || r.pos <= pos || seen.has(key)) continue;
    seen.add(key);
    const leg = await transitLeg(env, o.I, ti, dep.ymd, pos, r.pos); // seul paquet de courses lu : celui de la course retenue
    if (!leg || leg.from.cancelled) continue;
    const legs = [];
    if (o.d > 30) legs.push(walkLeg(from, { ...leg.from }, +new Date(leg.startTime) - walkSec(o.d) * 1000));
    legs.push(leg);
    if (r.d.d > 30) legs.push(walkLeg({ ...leg.to }, to, +new Date(leg.endTime)));
    const st = legs[0].startTime, en = legs[legs.length - 1].endTime;
    res.itineraries.push({ duration: Math.round((new Date(en) - new Date(st)) / 1000), startTime: st, endTime: en, transfers: 0, legs });
  }
  // Trajets avec une correspondance — « rencontre au milieu », calculé dans le téléphone :
  // 1) courses qui arrivent à destination → tous leurs arrêts précédents sont des « pôles de correspondance »
  // 2) aux pôles (et arrêts à moins de 250 m), on cherche les courses venant de l'arrêt de départ
  // Aucune course de départ n'est chargée inutilement : seules les dalles des pôles sont lues.
  if (q.get('maxTransfers') !== '0' && !res.itineraries.length && reach.size && Date.now() - T0 < 15e3) { /* v394 : aucune course n'arrive à destination (reach vide) = pôles inutiles */ // trajet direct trouvé : on l'affiche tout de suite
    const MIN_TR = 120e3, MAX_WAIT = 60 * 60e3;
    const hubs = new Map(); // I.id|g → [{ I, ti, ymd, p, dep, r }]
    const reachList = [...reach.entries()].sort((a, b) => a[1].sc - b[1].sc).slice(0, 40);
    const reachTrips = await pmap(reachList, ([k, r]) => { const parts = k.split('|'); parts.pop(); return trip(env, r.d.I, +parts.pop()).catch(() => null); });
    for (const [ri_, [k, r]] of reachList.entries()) {
      const parts = k.split('|'), ymd = parts.pop(), ti = parts.pop();
      const I = r.d.I, t = reachTrips[ri_]; if (!t) continue;
      const base = dayBase(I.tz, +ymd), st = t.tr[4];
      for (let p = 0; p < r.pos; p++) {
        const hk = I.id + '|' + st[p][0]; let a = hubs.get(hk); if (!a) hubs.set(hk, (a = []));
        a.push({ I, ti: +ti, ymd: +ymd, p, dep: base + st[p][2] * 1000, r, s: t.B.s[st[p][0]] });
      }
    }
    // Grille des pôles (cases d'environ 250 m) : retrouve sans téléchargement les pôles proches d'un arrêt
    const cell = (la, lo) => Math.floor(la / 0.0025) + ':' + Math.floor(lo / 0.0035), grid = new Map();
    for (const [hk, list] of hubs) { const hs = list[0].s; if (!hs) continue; const c = cell(hs[2], hs[3]); (grid.get(c) || grid.set(c, []).get(c)).push(hk); }
    const hubsNear = (s) => { const out = [], cy = Math.floor(s[2] / 0.0025), cx = Math.floor(s[3] / 0.0035);
      for (let dy = -1; dy <= 1; dy++) for (let dx = -1; dx <= 1; dx++) for (const hk of grid.get((cy + dy) + ':' + (cx + dx)) || []) {
        const hs = hubs.get(hk)[0].s, d = km({ lat: s[2], lon: s[3] }, { lat: hs[2], lon: hs[3] }) * 1000; if (d <= 250) out.push({ hk, d }); }
      return out; };
    // Courses au départ : la première de chaque ligne et direction ; on suit leur parcours et on cherche un pôle à chaque arrêt
    const firstBy = new Map(), perRoute = new Set();
    for (const c of cands) {
      const rk = c.o.I.id + '|' + c.dep.e[4] + '|' + c.dep.e[5]; if (perRoute.has(rk)) continue; perRoute.add(rk);
      const k = c.o.I.id + '|' + c.dep.e[1] + '|' + c.dep.ymd; if (!firstBy.has(k)) firstBy.set(k, c);
      if (firstBy.size >= 40) break;
    }
    const firstArr = [...firstBy.values()], firstTrips = await pmap(firstArr, (c) => trip(env, c.o.I, c.dep.e[1]).catch(() => null));
    const bestBy = new Map();
    for (const [fi, c] of firstArr.entries()) {
      const t = firstTrips[fi]; if (!t) continue;
      const I = c.o.I, base = dayBase(I.tz, c.dep.ymd), st = t.tr[4];
      for (let p = c.dep.e[2] + 1; p < st.length; p++) {
        const s0 = t.B.s[st[p][0]]; if (!s0) continue;
        const arr = base + st[p][1] * 1000;
        for (const { hk, d } of hubsNear(s0)) for (const h of hubs.get(hk)) {
          if (h.I === I && h.ti === c.dep.e[1]) continue;
          if (h.dep < arr + Math.max(MIN_TR, walkSec(d) * 1000) || h.dep > arr + MAX_WAIT) continue;
          const key = I.id + '|' + c.dep.e[1] + '|' + c.dep.ymd, cur = bestBy.get(key);
          if (!cur || h.r.sc < cur.best.sc || (h.r.sc === cur.best.sc && h.dep > cur.best.dep)) bestBy.set(key, { c, best: { p, x: { e: [0, h.ti, h.p], ymd: h.ymd }, r: h.r, nb: { I: h.I, d }, sc: h.r.sc, dep: h.dep } });
        }
      }
    }
    dbg.reach = reach.size; dbg.hubs = hubs.size; dbg.firstTrips = firstArr.length; dbg.t1 = Date.now() - T0;
    const found = [...bestBy.values()];
    for (const { c, best } of found.sort((a, b) => a.best.sc - b.best.sc).slice(0, n)) {
      const { o, dep } = c, { x, r, p } = best;
      const l1 = await transitLeg(env, o.I, dep.e[1], dep.ymd, dep.e[2], p);
      const l2 = await transitLeg(env, best.nb.I, x.e[1], x.ymd, x.e[2], r.pos); if (!l1 || !l2) continue;
      if (l1.from.cancelled || l2.from.cancelled || +new Date(l2.startTime) < +new Date(l1.endTime) + 60e3) continue;
      const legs = [];
      if (o.d > 30) legs.push(walkLeg(from, { ...l1.from }, +new Date(l1.startTime) - walkSec(o.d) * 1000));
      legs.push(l1);
      if (best.nb.d > 30) legs.push(walkLeg({ ...l1.to }, { ...l2.from }, +new Date(l1.endTime)));
      legs.push(l2);
      if (r.d.d > 30) legs.push(walkLeg({ ...l2.to }, to, +new Date(l2.endTime)));
      const st = legs[0].startTime, en = legs[legs.length - 1].endTime;
      res.itineraries.push({ duration: Math.round((new Date(en) - new Date(st)) / 1000), startTime: st, endTime: en, transfers: 1, legs });
    }
    // Deux correspondances (ex. bus → train → bus) : seulement si rien n'a été trouvé avec une seule
    if (false) { // (ancienne méthode « 2 correspondances », remplacée par la recherche de proche en proche ci-dessous)
      const MAXB = 50;
      // Heure limite d'arrivée à chaque arrêt proche d'un pôle pour attraper la dernière course
      const LA = new Map();
      for (const [nk, e] of near) for (const { hk, d } of e.list) for (const h of hubs.get(hk)) { const t = h.dep - Math.max(MIN_TR, walkSec(d) * 1000); if (t > (LA.get(nk) ?? 0)) LA.set(nk, t); }
      // Courses intermédiaires B qui arrivent à ces arrêts (trains d'abord, puis par heure d'arrivée)
      const bs = [];
      for (const [nk, e] of near) {
        const la = LA.get(nk); if (!la) continue;
        for (const x of await departures(env, { I: e.I, g: e.g2, k: e.k }, t0 + 5 * 60e3, la, true)) {
          if (x.ms > la || x.e[2] === 0) continue;
          const rt = x.T.r?.[x.e[4]]?.[2] ?? 3, rail = rt === 2 || (rt >= 100 && rt < 200);
          bs.push({ e, nk, x, rail });
        }
      }
      const seenB = new Set(), chosen = [];
      for (const b of bs.sort((u, v) => (v.rail - u.rail) || (v.x.ms - u.x.ms))) { const k = b.e.I.id + '|' + b.x.e[1] + '|' + b.x.ymd; if (seenB.has(k)) continue; seenB.add(k); chosen.push(b); if (chosen.length >= MAXB) break; }
      // Pôles de 2e niveau : arrêts desservis par B avant l'arrivée au pôle
      const hubs2 = new Map();
      for (const b of chosen) {
        const I = b.e.I, t = await trip(env, I, b.x.e[1]); if (!t) continue;
        const base = dayBase(I.tz, b.x.ymd), st = t.tr[4];
        for (let p = 0; p < b.x.e[2]; p++) { const s0 = t.B.s[st[p][0]]; if (!s0 || km(from, { lat: s0[2], lon: s0[3] }) > 40) continue; // pôle à portée d'une course depuis le départ
          const hk = I.id + '|' + st[p][0]; let a = hubs2.get(hk); if (!a) hubs2.set(hk, (a = [])); a.push({ b, p, dep: base + st[p][2] * 1000, s: t.B.s[st[p][0]] }); }
      }
      const near2 = new Map();
      for (const [hk, list] of hubs2) {
        const I = list[0].b.e.I, hs = list[0].s; if (!hs) continue;
        const T = await tile(env, I, hs[5]); if (!T) continue;
        for (const [g2, s2] of Object.entries(T.s)) {
          const d = km({ lat: hs[2], lon: hs[3] }, { lat: s2[2], lon: s2[3] }) * 1000; if (d > 250) continue;
          const nk = I.id + '|' + g2; let e = near2.get(nk); if (!e) near2.set(nk, (e = { I, g2: +g2, k: hs[5], list: [] })); e.list.push({ hk, d });
        }
      }
      const best2 = new Map();
      for (const e of near2.values()) {
        for (const x of await departures(env, { I: e.I, g: e.g2, k: e.k }, t0, t0 + win + 3 * 3600e3, true)) {
          const c = firstBy.get(e.I.id + '|' + x.e[1] + '|' + x.ymd); if (!c || x.e[2] <= c.dep.e[2]) continue;
          for (const { hk, d } of e.list) for (const h2 of hubs2.get(hk)) {
            if (h2.dep < x.ms + Math.max(MIN_TR, walkSec(d) * 1000) || h2.dep > x.ms + MAX_WAIT) continue;
            // B arrive au pôle : meilleure course finale possible
            const b = h2.b, arrB = b.x.ms; let fin = null;
            for (const { hk: hk1, d: d1 } of b.e.list) for (const h of hubs.get(hk1)) {
              if (h.dep < arrB + Math.max(MIN_TR, walkSec(d1) * 1000) || h.dep > arrB + MAX_WAIT) continue;
              if (!fin || h.r.sc < fin.h.r.sc) fin = { h, d1 };
            }
            if (!fin) continue;
            const key = c.o.I.id + '|' + c.dep.e[1] + '|' + c.dep.ymd, cur = best2.get(key);
            if (!cur || fin.h.r.sc < cur.fin.h.r.sc) best2.set(key, { c, x, d, h2, fin });
          }
        }
      }
      for (const { c, x, d, h2, fin } of [...best2.values()].sort((a, b) => a.fin.h.r.sc - b.fin.h.r.sc).slice(0, n)) {
        const { o, dep } = c, b = h2.b, h = fin.h;
        const l1 = await transitLeg(env, o.I, dep.e[1], dep.ymd, dep.e[2], x.e[2]);
        const l2 = await transitLeg(env, b.e.I, b.x.e[1], b.x.ymd, h2.p, b.x.e[2]);
        const l3 = await transitLeg(env, h.I, h.ti, h.ymd, h.p, h.r.pos); if (!l1 || !l2 || !l3) continue;
        if ([l1, l2, l3].some((l) => l.from.cancelled) || +new Date(l2.startTime) < +new Date(l1.endTime) + 60e3 || +new Date(l3.startTime) < +new Date(l2.endTime) + 60e3) continue;
        const legs = [];
        if (o.d > 30) legs.push(walkLeg(from, { ...l1.from }, +new Date(l1.startTime) - walkSec(o.d) * 1000));
        legs.push(l1); if (d > 30) legs.push(walkLeg({ ...l1.to }, { ...l2.from }, +new Date(l1.endTime)));
        legs.push(l2); if (fin.d1 > 30) legs.push(walkLeg({ ...l2.to }, { ...l3.from }, +new Date(l2.endTime)));
        legs.push(l3); if (h.r.d.d > 30) legs.push(walkLeg({ ...l3.to }, to, +new Date(l3.endTime)));
        const st = legs[0].startTime, en = legs[legs.length - 1].endTime;
        res.itineraries.push({ duration: Math.round((new Date(en) - new Date(st)) / 1000), startTime: st, endTime: en, transfers: 2, legs });
      }
    }
    // Autant de correspondances que nécessaire : recherche par étapes (RAPTOR simplifié, dans le téléphone)
    // aucune course n'arrive à destination dans ce créneau (ex. le soir) : inutile de chercher des correspondances, on passe au créneau suivant
    if (!reach.size) dbg.skip = 'aucune course vers l’arrivée dans ce créneau';
    else if (dbg.oDeps === 0) dbg.skip = 'aucun départ depuis le point de départ dans ce créneau';
    if (dbg.skip) { // prochain départ réel depuis le point de départ (pour ne pas sauter le premier bus du matin)
      const nx = await pmap(origins, (o) => departures(env, o, t0 + win, t0 + win + 20 * 3600e3).catch(() => []));
      let m = Infinity; for (const l of nx) for (const x of l) if (x.ms < m) m = x.ms;
      if (m < Infinity) dbg.nextDep = m; }
    if (!dbg.skip && !res.itineraries.length && Date.now() - T0 < 30e3) {
      let tt = t0; const tR = Date.now();
      for (let k = 0; k < 1; k++) { // un seul calcul : les suivants via « plus tard » (3x plus rapide) // trajets suivants seulement si le premier a été rapide
        const it = await raptor(env, from, to, origins, dests, tt, reach, relaxWalk, dbg, q.get('maxTransfers') ? Math.max(4, +q.get('maxTransfers')) : 8, Math.max(5e3, 40e3 - (Date.now() - T0)));
        if (!it) break;
        res.itineraries.push(it);
        const ft = it.legs.find((l) => l.mode !== 'WALK'); tt = +new Date(ft.scheduledStartTime || ft.startTime) - (ft.from && it.legs[0].mode === 'WALK' ? it.legs[0].duration * 1000 : 0) + 60e3;
      }
    }
    const directs = res.itineraries.filter((i) => !i.transfers);
    res.itineraries = res.itineraries.filter((i) => !i.transfers || !directs.some((d) => d.startTime >= i.startTime && d.endTime <= i.endTime))
      .sort((a, b) => new Date(a.startTime) - new Date(b.startTime)).slice(0, n);
  }
  res.itineraries = dedupLoops(res.itineraries);
  const last = res.itineraries.at(-1);
  if (last) res.nextPageCursor = iso(+new Date(last.legs.find((l) => l.mode !== 'WALK').scheduledStartTime) + 60e3);
  return json(res);
}

// Recherche à correspondances multiples : à chaque étape, on prend les courses au départ des arrêts atteints
// et on note l'heure d'arrivée la plus tôt à chaque arrêt. Les arrêts trop loin pour battre le meilleur trajet sont ignorés.
// Exécute fn sur chaque élément, plusieurs à la fois (les fichiers se téléchargent en parallèle au lieu de l'un après l'autre)
async function pmap(list, fn, conc = 64) { // 64 fichiers lus en même temps (avant 24)
  const out = new Array(list.length); let i = 0;
  await Promise.all([...Array(Math.min(conc, list.length))].map(async () => { while (i < list.length) { const j = i++; out[j] = await fn(list[j], j); } }));
  return out;
}

// ---------- Moteur rapide : RAPTOR sur l'horaire compact d'un jour (fichier « rt » préparé par l'indexation, format 10) ----------
const rtMem = new Map(), ENGDAYS = new Map(); let ENGERR = '';
/* v393 : cache moteur LRU multi-sources. Avant, charger FR/LU évinçait CH (et
   inversement) : la chaîne longue distance redécodait les mêmes packs toutes
   les ~0,23 s (journal 2026-12-23 07 h 52, 200 358 courses CH relues en boucle).
   On garde jusqu'à 6 sources / 600 000 courses du jour, éviction LRU seulement. */
const lruTouch = (m, k) => { const v = m.get(k); if (v !== undefined) { m.delete(k); m.set(k, v); } return v; };
const lruPrune = (m, max, keep) => { while (m.size > max) { const k = m.keys().next().value; if (k === keep) break; m.delete(k); } };
function engDaysKeep(id) { lruTouch(ENGDAYS, id);
  const total = () => [...ENGDAYS.values()].reduce((t, L) => t + L.reduce((u, d) => u + (d.nTr || 0), 0), 0);
  while (ENGDAYS.size > 1 && (ENGDAYS.size > 6 || total() > 600000)) { const old = ENGDAYS.keys().next().value; if (old === id) break;
    ENGDAYS.delete(old); ENG.delete(old); for (const k of [...rtMem.keys()]) if (k.startsWith(`idx/${old}/o/`)) rtMem.delete(k); } } // ENGDAYS : moteurs réduits par jour (téléphone), pour retrouver une course de la veille ou du lendemain // dernière erreur de chargement du moteur (diagnostic)
// Horaire compact v2 (entiers variables + différences) → tableaux du moteur
const ub64 = (b) => { const t = atob(b), u = new Uint8Array(t.length); for (let i = 0; i < t.length; i++) u[i] = t.charCodeAt(i); return u; };
const col64 = (c) => { if (!c) return null; const u = ub64(c.b); return c.w === 2 ? new Uint16Array(u.buffer, 0, u.length >> 1) : new Uint32Array(u.buffer, 0, u.length >> 2); };
const tripCols = (T) => { const lo = col64({ w: 4, b: T.nlo }), hi = ub64(T.nhi), n = new Float64Array(lo.length); for (let i = 0; i < n.length; i++) n[i] = hi[i] * 4294967296 + lo[i]; const shc = col64(T.sh); return { n, r: col64(T.r), h: col64(T.h), sh: shc, sh1: !!shc }; };
const stopRows = (S) => { const G = S.g || 10, IH = S.ih ? col64({ w: 4, b: S.ih }) : null, s = new Array(S.la.length);
  for (let i = 0; i < s.length; i++) { const la = S.la[i], lo = S.lo[i]; s[i] = [IH ? (IH[i] ? '#' + IH[i] : '') : S.id[i], S.names[S.n[i]], la, lo, S.p[i], S.kx[i] || (Math.floor(la * G) + '_' + Math.floor(lo * G))]; } return s; };
// v5 : fichier commun des arrêts, lignes, directions et temps de changement (un seul par horaire, gardé en mémoire)
const BASEMEM = new Map();
function baseX(env, I, hb) { const k = I.id + '|' + hb; let p = lruTouch(BASEMEM, k); if (p) return p;
  p = (async () => { if (typeof window !== 'undefined' && window.bdCrumb) window.bdCrumb('moteur : arrêts et lignes (fichier commun ' + hb + ')'); const o = await env.BUCKET.get(`idx/${I.id}/o/${hb}.json`); if (!o) { ENGERR = I.id + ' : fichier commun absent (' + hb + ')'; return null; }
    const J = JSON.parse(new TextDecoder().decode(await bytesOf(o))), s = stopRows(J.s); let chg = null; if (J.c) { chg = new Int32Array(s.length); for (const [g, t] of Object.entries(J.c)) chg[+g] = t; }
    return { s, r: J.r, h: J.h, c: null, chg }; })();
  BASEMEM.set(k, p); if (typeof window !== 'undefined') lruPrune(BASEMEM, 32, k); /* v393 : ne plus évincer les bases des autres sources */ p.then((v) => { if (!v) BASEMEM.delete(k); }, () => BASEMEM.delete(k)); return p; }
const XMEM = new Map(); /* arrêts et lignes déjà lus, par fichier : un même fichier lu pour deux jours ne les relit pas (≈ 20 Mo de moins) */
function rtDecode(u, ymd, xk, keepList) {
  // ymd (téléphone) : seules les courses de ce jour sont gardées, lues directement dans le fichier (aucun tableau de tous les jours, aucune copie)
  let q = 0; const get = () => { let x = 0, s = 0, b; do { b = u[q++]; x |= (b & 127) << s; s += 7; } while (b & 128); return x >>> 0; }, gz = () => { const x = get(); return (x >>> 1) ^ -(x & 1); };
  const ver = get(); if (ver < 2 || ver > 5) return null;
  const nS = get(), R = get(), nTr = get(), nT2 = get();
  const rSO = new Int32Array(R + 1), rTO = new Int32Array(R + 1), rHO = new Int32Array(R + 1);
  for (let r = 0; r < R; r++) { const n = get(), m = get(); rSO[r + 1] = rSO[r] + n; rTO[r + 1] = rTO[r] + m; rHO[r + 1] = rHO[r] + n * m * 2; }
  const nRS = rSO[R], rStops = new Int32Array(nRS), tTi = new Int32Array(nTr), tSh = new Int32Array(nTr);
  const CR = typeof window !== 'undefined' && window.bdCrumb ? window.bdCrumb : () => {}; CR('moteur : lecture (' + nTr + ' courses, ' + rHO[R] + ' horaires dans le fichier)');
  { let p = 0; for (let i = 0; i < nRS; i++) rStops[i] = p += gz(); }
  { let p = 0; for (let i = 0; i < nTr; i++) tTi[i] = p += gz(); }
  if (ver >= 5) { for (let i = 0; i < nTr; i += 4) { const b = u[q++]; for (let j = 0; j < 4 && i+j < nTr; j++) { const v=(b>>(j*2))&3; tSh[i+j]=v===1?86400:v===2?-86400:0; } } } else for (let i = 0; i < nTr; i++) { const v = get(); tSh[i] = v === 1 ? 86400 : v === 2 ? -86400 : 0; } /* v376 */ /* 1 = course de la veille, 2 = course du lendemain (avant 4 h) */
  const qTm = q; // début des horaires : on les saute d'abord pour lire la liste des courses du jour, placée après
  for (let k = rHO[R]; k > 0; k--) { while (u[q++] & 128); }
  const trO = new Int32Array(nS + 1); for (let i = 0; i < nS; i++) trO[i + 1] = trO[i] + get();
  const trTo = new Int32Array(nT2), trSec = new Int32Array(nT2);
  for (let i = 0; i < nS; i++) for (let o = trO[i]; o < trO[i + 1]; o++) { trTo[o] = i + gz(); trSec[o] = get(); }
  let days = null, keep = null;
  if (ver >= 3) { days = new Map(); const nd = get();
    for (let k = 0; k < nd; k++) { const y = get(), c = get(), on = ymd == null || y === ymd ? new Uint8Array((nTr + 7) >> 3) : null; let p = 0;
      for (let i = 0; i < c; i++) { p += get(); if (on) on[p >> 3] |= 1 << (p & 7); } if (on) days.set(y, on); }
    if (ymd != null) keep = days.get(ymd) || new Uint8Array((nTr + 7) >> 3); }
  if (keepList) { keep = new Uint8Array((nTr + 7) >> 3); for (const i of keepList) if (i < nTr) keep[i >> 3] |= 1 << (i & 7); } /* fichier unique : courses communes du jour (liste dans le morceau de la semaine) */
  const qEnd = q;
  // horaires : seulement les courses gardées (minutes sur 2 octets)
  let nR = rTO, nH = rHO, nTi = tTi, nSh = tSh, gmap = null, NT = nTr;
  if (keep) { nR = new Int32Array(R + 1); nH = new Int32Array(R + 1);
    for (let r = 0; r < R; r++) { let m = 0; for (let gi = rTO[r]; gi < rTO[r + 1]; gi++) if (keep[gi >> 3] & (1 << (gi & 7))) m++; nR[r + 1] = nR[r] + m; nH[r + 1] = nH[r] + m * (rSO[r + 1] - rSO[r]) * 2; }
    NT = nR[R]; nTi = new Int32Array(NT); nSh = new Int32Array(NT); gmap = new Int32Array(NT); }
  const tm = new Int16Array(nH[R]); q = qTm;
  { let cur = new Int32Array(64), prv = new Int32Array(64), k = 0;
    for (let r = 0; r < R; r++) { const n2 = (rSO[r + 1] - rSO[r]) * 2, m = rTO[r + 1] - rTO[r];
      if (cur.length < n2) { cur = new Int32Array(n2); prv = new Int32Array(n2); }
      let o = nH[r];
      for (let j = 0; j < m; j++) { const gi = rTO[r] + j;
        if (j === 0) for (let i = 0; i < n2; i++) cur[i] = gz() + (i ? cur[i - 1] : 0);
        else for (let i = 0; i < n2; i++) cur[i] = prv[i] + gz() + (i ? cur[i - 1] - prv[i - 1] : 0);
        if (!keep || keep[gi >> 3] & (1 << (gi & 7))) { for (let i = 0; i < n2; i++) tm[o + i] = Math.floor(cur[i] / 60); o += n2;
          if (keep) { nTi[k] = tTi[gi]; nSh[k] = tSh[gi]; gmap[k] = gi; k++; } }
        const t = prv; prv = cur; cur = t; } } }
  q = qEnd; CR('moteur : horaires du jour lus (' + NT + ' courses)');
  const srO = new Int32Array(nS + 1); for (let i = 0; i < nRS; i++) srO[rStops[i] + 1]++; for (let i = 0; i < nS; i++) srO[i + 1] += srO[i];
  const srR = new Int32Array(nRS), srP = new Int32Array(nRS), fill = srO.slice(0, nS);
  for (let r = 0; r < R; r++) for (let i = rSO[r]; i < rSO[r + 1]; i++) { const o = fill[rStops[i]]++; srR[o] = r; srP[o] = i - rSO[r]; }
  let X = null;
  if (ver >= 4) { const L = get(); if (xk && XMEM.has(xk)) { X = lruTouch(XMEM, xk); q += L; CR('moteur : arrêts et lignes déjà en mémoire'); } else { CR('moteur : arrêts et lignes (' + Math.round(L / 1024) + ' Ko)'); X = JSON.parse(new TextDecoder().decode(u.subarray(q, q + L))); q += L; }
    if (X && X.v === 5) { X = { b: X.b, t: null, tc: tripCols(X.t) }; } /* arrêts et lignes : fichier commun (baseX) */
    else if (X && (X.v === 2 || X.v === 3 || X.v === 4)) {
      const ub = (b) => { const t = atob(b), u = new Uint8Array(t.length); for (let i = 0; i < t.length; i++) u[i] = t.charCodeAt(i); return u; }, col = (c) => { if (!c) return null; const u = ub(c.b); return c.w === 2 ? new Uint16Array(u.buffer, 0, u.length >> 1) : new Uint32Array(u.buffer, 0, u.length >> 2); };
      const S = X.s, G = S.g || 10, IH = S.ih ? col({ w: 4, b: S.ih }) : null, s = new Array(S.la.length);
      for (let i = 0; i < s.length; i++) { const la = S.la[i], lo = S.lo[i]; s[i] = [IH ? (IH[i] ? '#' + IH[i] : '') : S.id[i], S.names[S.n[i]], la, lo, S.p[i], S.kx[i] || (Math.floor(la * G) + '_' + Math.floor(lo * G))]; }
      const T = X.t, cp = []; if (T.nlo) { const lo = col({ w: 4, b: T.nlo }), hi = ub(T.nhi), n = new Float64Array(lo.length); for (let i = 0; i < n.length; i++) n[i] = hi[i] * 4294967296 + lo[i]; const shc = col(T.sh); X = { s, r: X.r, h: X.h, t: null, tc: { n, r: col(T.r), h: col(T.h), sh: shc, sh1: !!shc }, c: X.c }; } else if (T.n) { X = { s, r: X.r, h: X.h, t: null, tc: { n: Float64Array.from(T.n), r: T.r, h: T.h, sh: T.sh }, c: X.c }; } else { let prev = ''; for (let i = 0; i < T.s.length; i++) { const id = prev.slice(0, T.p[i]) + T.s[i]; if (!(i & 63)) cp.push(id); prev = id; }
      X = { s, r: X.r, h: X.h, t: null, tc: { p: T.p, s: T.s, r: T.r, h: T.h, sh: T.sh, cp }, c: X.c }; } } }
  if (xk && X && !XMEM.has(xk)) { XMEM.set(xk, X); lruPrune(XMEM, typeof window !== 'undefined' ? 3 : 2, xk) /* v498 */; /* v393 */ }
  let chg = null; if (X && X.c) { chg = new Int32Array(nS); for (const [g, t] of Object.entries(X.c)) chg[+g] = t; }
  CR('moteur : prêt');
  return { nS, R, nTr: NT, rSO, rStops, rTO: nR, tTi: nTi, tSh: nSh, rHO: nH, tm, tmU: 60, srO, srR, srP, trO, trTo, trSec, days: keep ? null : days, gmap, X, chg };
}
// course n° gi : [id, ligne, direction, tracé] (lue dans les colonnes ; D.gmap = numéro d'origine si le fichier a été réduit au jour)
function xT(D, gi) { const X = D.X; if (!X) return null; if (D.gmap) gi = D.gmap[gi]; if (X.t) return X.t[gi];
  const c = X.tc; if (c.n) return ['#' + c.n[gi], c.r[gi], c.h[gi], c.sh1 ? c.sh[gi] - 1 : c.sh ? c.sh[gi] : -1]; /* numéro de course (v3) */ let id = c.cp[gi >> 6]; for (let i = (gi & ~63) + 1; i <= gi; i++) id = id.slice(0, c.p[i]) + c.s[i];
  return [id, c.r[gi], c.h[gi], c.sh[gi]]; }
// (3) téléphone : seulement les courses du jour demandé (les autres jours du fichier ne restent pas en mémoire)
function rtCompact(D, ymd) {
  const on = D.days && D.days.get(ymd); if (!on) return null;
  const R = D.R, rTO = new Int32Array(R + 1), rHO = new Int32Array(R + 1);
  for (let r = 0; r < R; r++) { let m = 0; for (let gi = D.rTO[r]; gi < D.rTO[r + 1]; gi++) if (on[gi >> 3] & (1 << (gi & 7))) m++; const n = D.rSO[r + 1] - D.rSO[r]; rTO[r + 1] = rTO[r] + m; rHO[r + 1] = rHO[r] + m * n * 2; }
  const nTr = rTO[R], tTi = new Int32Array(nTr), tSh = new Int32Array(nTr), gmap = new Int32Array(nTr), tm = new Int16Array(rHO[R]);
  for (let r = 0; r < R; r++) { const n2 = (D.rSO[r + 1] - D.rSO[r]) * 2; let k = rTO[r];
    for (let gi = D.rTO[r], j = 0; gi < D.rTO[r + 1]; gi++, j++) { if (!(on[gi >> 3] & (1 << (gi & 7)))) continue;
      tTi[k] = D.tTi[gi]; tSh[k] = D.tSh[gi]; gmap[k] = D.gmap ? D.gmap[gi] : gi; tm.set(D.tm.subarray(D.rHO[r] + j * n2, D.rHO[r] + (j + 1) * n2), rHO[r] + (k - rTO[r]) * n2); k++; } }
  return { ...D, nTr, rTO, rHO, tTi, tSh, tm, gmap, days: null, on: null, giOf: null };
}
async function rtData(env, I, ymd) {
  const D0 = await rtData0(env, I, ymd); if (!D0) return null; if (D0.X) ENG.set(I.id, D0);
  if (!D0.days) return D0;
  const on = D0.days.get(ymd); return on ? { ...D0, on } : null; // fichier par bloc : courses qui roulent ce jour-là
}
// ---- Moteur découpé par régions (cases de 1° ≈ 100 km, v375) ----
const ZSET = new Map(); // source → régions voulues (départ, arrivée, entre les deux, arrêts consultés)
function zonesFor(P) { const z = new Set(), far = P.length > 1 && Math.max(...P.map((p) => Math.abs(p.lat - P[0].lat) + Math.abs(p.lon - P[0].lon))) > 1, // long trajet : couloir étroit (mémoire du téléphone)
    A = far ? [-0.3, 0, 0.3] : [-0.15, 0, 0.15], Bo = far ? [0] : [-0.2, 0, 0.2], add = (la, lo) => { for (const da of A) for (const db of Bo) z.add(Math.floor(la + da) + '_' + Math.floor(lo + db)); }; /* v375 : régions de 1° */
  for (const p of P) { add(p.lat, p.lon); if (far) for (const da of [-0.15, 0.15]) for (const db of [-0.2, 0.2]) z.add(Math.floor(p.lat + da) + '_' + Math.floor(p.lon + db)); } // départ et arrivée : toujours avec leurs alentours
  for (let i = 1; i < P.length; i++) { const a = P[i - 1], b = P[i], n = Math.ceil(Math.max(Math.abs(a.lat - b.lat), Math.abs(a.lon - b.lon)) / 0.1); for (let k = 1; k < n; k++) add(a.lat + (b.lat - a.lat) * k / n, a.lon + (b.lon - a.lon) * k / n); }
  return z; }
function zoneAdd(I, la, lo) { const s = ZSET.get(I.id); if (!s) return; for (const z of zonesFor([{ lat: la, lon: lo }])) s.add(z); }
function rtHashes(I) { const out = I.rtBase ? [I.rtBase] : []; for (const v of [...Object.values(I.rt || {}), ...Object.values(I.rtPrev || {})]) { if (typeof v === 'string') out.push(v.split('@')[0]); else if (v) out.push(...Object.values(v).map((h) => String(h).split('@')[0])); } for (const P of Object.values(I.rtPacks || {})) for (const o of P.one || []) if (o && o.h) out.push(o.h); return [...new Set(out)]; }
// Assemble plusieurs régions en un seul horaire (mêmes numéros d'arrêts et de courses dans toutes les régions ; lignes en double gardées une fois)
function rtMerge(L) {
  const nS = L[0].nS, keep = [], seen = new Set();
  for (const D of L) for (let r = 0; r < D.R; r++) { const k = D.rStops.subarray(D.rSO[r], D.rSO[r + 1]).join(','); if (seen.has(k)) continue; seen.add(k); keep.push([D, r]); }
  const R = keep.length, rSO = new Int32Array(R + 1), rTO = new Int32Array(R + 1), rHO = new Int32Array(R + 1);
  keep.forEach(([D, r], i) => { rSO[i + 1] = rSO[i] + D.rSO[r + 1] - D.rSO[r]; rTO[i + 1] = rTO[i] + D.rTO[r + 1] - D.rTO[r]; rHO[i + 1] = rHO[i] + D.rHO[r + 1] - D.rHO[r]; });
  const nTr = rTO[R], rStops = new Int32Array(rSO[R]), tTi = new Int32Array(nTr), tSh = new Int32Array(nTr), tm = new Int32Array(rHO[R]), xt = new Array(nTr), days = new Map();
  for (const D of L) if (D.days) for (const y of D.days.keys()) if (!days.has(y)) days.set(y, new Uint8Array((nTr + 7) >> 3));
  keep.forEach(([D, r], i) => { rStops.set(D.rStops.subarray(D.rSO[r], D.rSO[r + 1]), rSO[i]); tm.set(D.tm.subarray(D.rHO[r], D.rHO[r + 1]), rHO[i]);
    for (let j = 0, m = D.rTO[r + 1] - D.rTO[r]; j < m; j++) { const gi = D.rTO[r] + j, ni = rTO[i] + j; tTi[ni] = D.tTi[gi]; tSh[ni] = D.tSh[gi]; xt[ni] = D.X ? xT(D, gi) : null;
      if (D.days) for (const [y, on] of D.days) if (on[gi >> 3] & (1 << (gi & 7))) days.get(y)[ni >> 3] |= 1 << (ni & 7); } });
  const trO = new Int32Array(nS + 1), src = new Array(nS); for (let s = 0; s < nS; s++) { const D = L.find((d) => d.trO[s + 1] > d.trO[s]); src[s] = D; trO[s + 1] = trO[s] + (D ? D.trO[s + 1] - D.trO[s] : 0); }
  const trTo = new Int32Array(trO[nS]), trSec = new Int32Array(trO[nS]);
  for (let s = 0; s < nS; s++) { const D = src[s]; if (!D) continue; trTo.set(D.trTo.subarray(D.trO[s], D.trO[s + 1]), trO[s]); trSec.set(D.trSec.subarray(D.trO[s], D.trO[s + 1]), trO[s]); }
  const srO = new Int32Array(nS + 1); for (let i = 0; i < rSO[R]; i++) srO[rStops[i] + 1]++; for (let i = 0; i < nS; i++) srO[i + 1] += srO[i];
  const srR = new Int32Array(rSO[R]), srP = new Int32Array(rSO[R]), fill = srO.slice(0, nS);
  for (let r = 0; r < R; r++) for (let i = rSO[r]; i < rSO[r + 1]; i++) { const o = fill[rStops[i]]++; srR[o] = r; srP[o] = i - rSO[r]; }
  let X = null, chg = null;
  if (L[0].X) { const s = new Array(nS); for (let i = 0; i < nS; i++) { let v = null; for (const D of L) { const x = D.X.s[i]; if (x && x[0]) { v = x; break; } } s[i] = v || L[0].X.s[i]; }
    X = { s, r: Object.assign({}, ...L.map((D) => D.X.r)), h: Object.assign({}, ...L.map((D) => D.X.h)), t: xt, c: Object.assign({}, ...L.map((D) => D.X.c || {})) }; }
  for (const D of L) if (D.chg) { chg ||= new Int32Array(nS); for (let i = 0; i < nS; i++) if (D.chg[i] > chg[i]) chg[i] = D.chg[i]; }
  return { nS, R, nTr, rSO, rStops, rTO, tTi, tSh, rHO, tm, tmU: L[0].tmU || 1, srO, srR, srP, trO, trTo, trSec, days: days.size ? days : null, X, chg, merged: L.length };
}
// Moteur autonome (format 12) : arrêts, courses et lignes lus dans le fichier du moteur, sans autre fichier d'horaire
const ENG = new Map(); // source → horaire décodé avec affichage
function engineTrip(D, ti) {
  if (!D || !D.X) return null;
  if (!D.giOf) { D.giOf = new Map(); for (let i = 0; i < D.nTr; i++) if (!D.giOf.has(D.tTi[i]) || !D.tSh[i]) D.giOf.set(D.tTi[i], i); }
  const gi = D.giOf.get(ti); if (gi == null) return null;
  let lo = 0, hi = D.R - 1; while (lo < hi) { const m = (lo + hi + 1) >> 1; if (D.rTO[m] <= gi) lo = m; else hi = m - 1; }
  const r = lo, j = gi - D.rTO[r], so = D.rSO[r], n = D.rSO[r + 1] - so, ho = D.rHO[r], sh = D.tSh[gi], st = [];
  for (let p = 0; p < n; p++) st.push([D.rStops[so + p], D.tmU*D.tm[ho + (j * n + p) * 2] + sh, D.tmU*D.tm[ho + (j * n + p) * 2 + 1] + sh, 0]);
  const x = xT(D, gi); return { tr: [x[0], x[1], 0, x[2], st, x[3]], B: { s: D.X.s, r: D.X.r, h: D.X.h } };
}
function engineNear(D, p, radiusM) {
  const S = D.X.s; if (!D.grid) { D.grid = new Map(); S.forEach((s, g) => { const k = Math.floor(s[2] * 100) + '_' + Math.floor(s[3] * 100); (D.grid.get(k) || D.grid.set(k, []).get(k)).push(g); }); }
  const out = [], dLa = Math.ceil(radiusM / 1110) + 1, dLo = Math.ceil(radiusM / (1110 * Math.cos(p.lat * Math.PI / 180))) + 1, a0 = Math.floor(p.lat * 100), b0 = Math.floor(p.lon * 100);
  for (let a = a0 - dLa; a <= a0 + dLa; a++) for (let b = b0 - dLo; b <= b0 + dLo; b++) for (const g of D.grid.get(a + '_' + b) || []) { const s = S[g], d = km(p, { lat: s[2], lon: s[3] }) * 1000; if (d <= radiusM) out.push({ g, s, d }); }
  return out;
}
// charge le moteur du jour pour toutes les sources (arrêts, courses, départs viennent de ce fichier)
// téléphone : un seul horaire par pays et par jour, le plus récent dès son premier jour (deux moteurs suisses entiers font planter Safari)
// même horaire, autre année (ex. ch-otd-gtfs-2026 / -2027) : seulement ces sources se remplacent, pas deux réseaux différents du même pays (Eurostar / FlixBus)
const feedFam = (x) => (x.country || '') + ':' + String(x.id || '').replace(/[-_]?20\d\d(?!\d)/g, '');
function oneFeedPerDay(list, ymdOf) { if (typeof window === 'undefined') return list;
  const by = new Map(); for (const x of list) { const k = x.country || ''; (by.get(k) || by.set(k, []).get(k)).push(x); }
  const out = []; for (const L of by.values()) { if (L.length < 2) { out.push(...L); continue; }
    const first = (x) => Math.min(...Object.keys(x.rt || {}).map(Number)), y = ymdOf(L[0]);
    // le plus récent qui a déjà commencé ce jour-là (ex. 13.12 : 2027 remplace 2026, même si 2026 a encore quelques courses jusqu'au 18.12)
    const started = L.filter((x) => first(x) <= y); out.push(started.length ? started.sort((a, b) => first(b) - first(a))[0] : L.sort((a, b) => first(a) - first(b))[0]); }
  return out; }
function supersededToday(all, x) { if (typeof window === 'undefined') return false; /* téléphone : un seul moteur par pays, celui retenu pour la date réelle d'aujourd'hui (évite de charger 2026 et 2027 ensemble après minuit) */
  const fst = (o) => Math.min(...Object.keys(o.rt || {}).map(Number)), today = localYmd(x.tz, Date.now());
  return all.some((o) => o !== x && o.id !== x.id && (o.country || '') === (x.country || '') && o.rt && fst(o) <= today && fst(o) > fst(x)); }
async function engineLoad(env, t, pts) { // seulement les sources (pays/régions) qui couvrent les points donnés
  const P = (pts || []).filter((p) => p && isFinite(p.lat) && isFinite(p.lon));
  if (typeof window !== 'undefined' && !P.length && !ONLY) return []; // téléphone : sans point de parcours, aucun moteur téléchargé
  if (P.length) { const Z = zonesFor(P), PH = typeof window !== 'undefined'; for (const x of await infos(env)) { const s = (!PH && ZSET.get(x.id)) || new Set(); for (const z of Z) s.add(z); if (s.size > 40) { s.clear(); for (const z of Z) s.add(z); } ZSET.set(x.id, s); } } // téléphone : régions du trajet en cours seulement (avant : celles de toutes les recherches précédentes s'ajoutaient)
  const ALLI = await infos(env); let L = ONLY ? ALLI.filter((x) => x.id === ONLY && x.rt && x.rt[localYmd(x.tz, t)]) // réseaux combinés : la source demandée, même si un autre réseau du même pays existe
    : oneFeedPerDay(ALLI.filter((x) => x.rt && x.rt[localYmd(x.tz, t)] && !supersededToday(ALLI, x) && (!P.length || P.some((p) => inBox(x, p, 0.05)))), (x) => localYmd(x.tz, t));
  // téléphone (un seul moteur en mémoire) : la source la plus locale qui couvre le point de départ (ex. Suisse plutôt que France ou FlixBus pour Genève)
  if (typeof window !== 'undefined' && L.length > 1 && P.length) { const ar = (x) => (x.bbox ? (x.bbox[2] - x.bbox[0]) * (x.bbox[3] - x.bbox[1]) : 1e9), near = (x, p) => { try { return x.tileSet && x.tileSet.size ? tilesAround(x, p, 1500).length > 0 : inBox(x, p, 0.05); } catch { return inBox(x, p, 0.05); } };
    // d'abord les sources qui ont vraiment des arrêts près du départ (dalles), puis près de l'arrivée ; la plus petite zone en cas d'égalité
    const c0 = L.filter((x) => near(x, P[0])), c1 = c0.length ? c0 : P[1] ? L.filter((x) => near(x, P[1])) : []; L = [(c1.length ? c1 : L).sort((a, b) => ar(a) - ar(b))[0]]; }
  await Promise.all(L.map((x) => rtData(env, x, localYmd(x.tz, t)).catch((e) => { ENGERR = x.id + ' : ' + (e && e.message || e); return null; }))); return L; }
// Départs d'un arrêt calculés depuis le moteur (lignes qui passent à l'arrêt + courses qui roulent ce jour-là)
async function engineDeps(env, ref, t0, t1, withLast) {
  if (ref.s && isFinite(+ref.s[2])) zoneAdd(ref.I, +ref.s[2], +ref.s[3]); // région de l'arrêt (moteur découpé)
  const { I, g } = ref, y = localYmd(I.tz, t0), out = [], seen = new Set();
  const days = [y, ...(t1 > dayBase(I.tz, addDays(y, 1)) ? [addDays(y, 1)] : [])];
  for (const ymd of days) {
    const D = await rtData(env, I, ymd); if (!D || !D.X) return null; // pas couvert : ancien calcul
    const base = dayBase(I.tz, ymd), lo = (t0 - base) / 1000, hi = (t1 - base) / 1000, ON = D.on || null;
    for (let o = D.srO[g]; o < D.srO[g + 1]; o++) {
      const r = D.srR[o], p = D.srP[o], so = D.rSO[r], n = D.rSO[r + 1] - so, last = p === n - 1, ho = D.rHO[r];
      if (last && !withLast) continue;
      for (let j = 0, m = D.rTO[r + 1] - D.rTO[r]; j < m; j++) { const gi = D.rTO[r] + j; if (ON && !(ON[gi >> 3] & (1 << (gi & 7)))) continue;
        const t = D.tmU*D.tm[ho + (j * n + p) * 2 + (last ? 0 : 1)]; if (t < lo || t > hi) continue;
        const sh = D.tSh[gi], ti = D.tTi[gi], dy = sh ? addDays(ymd, -sh / 86400) : ymd, kk = ti + '@' + dy; if (seen.has(kk)) continue; seen.add(kk);
        const x = xT(D, gi); out.push({ ms: base + t * 1000, e: [t + sh, ti, p, 0, x[1], x[2], last ? 1 : 0], ymd: dy, T: { r: D.X.r, h: D.X.h, s: D.X.s } }); } }
  }
  return out.sort((a, b) => a.ms - b.ms);
}
// Déploiement étalé : chaque téléphone passe au nouveau fichier du moteur à son heure (tirée au hasard), téléchargé en arrière-plan
const RTFETCH = new Set();
function rtSlot(I, h) { // heure de passage de ce téléphone pour ce fichier
  let dev = 'x'; try { dev = localStorage.getItem('bd_dev') || (localStorage.setItem('bd_dev', Math.random().toString(36).slice(2)), localStorage.getItem('bd_dev')); } catch {}
  let x = 2166136261; for (const c of dev + h) x = Math.imul(x ^ c.charCodeAt(0), 16777619) >>> 0;
  return (I.rtAt || 0) + (x / 4294967296) * (I.rts || 1) * 864e5;
}
async function rtPick(env, I, ymd, z) { // z : région (moteur découpé), sinon fichier unique
  const nv = I.rt && I.rt[ymd], pv = I.rtPrev && I.rtPrev[ymd];
  if (nv && typeof nv === 'object' && z == null) return nv; // découpé : choix des régions plus loin
  const nh = z != null ? nv && nv[z] : nv, ph = z != null ? pv && typeof pv === 'object' && pv[z] : pv; if (!ph || ph === nh || !env.has) return nh;
  const kN = `idx/${I.id}/o/${nh}.json`, kP = `idx/${I.id}/o/${ph}.json`;
  if (await env.has(kN)) return nh;            // nouveau déjà téléchargé
  if (!(await env.has(kP))) return nh;         // pas d'ancien fichier (nouvel utilisateur, cache vidé) : le nouveau directement
  const slot = rtSlot(I, nh);
  if (!RTFETCH.has(kN) && typeof setTimeout !== 'undefined') { RTFETCH.add(kN); // jamais pendant le calcul ni à l'ouverture : à son heure, au plus tôt 1 à 3 min après
    const wait = Math.max(slot - Date.now(), 60e3 + Math.random() * 120e3); if (wait < 2 ** 31) setTimeout(() => env.BUCKET.get(kN).catch(() => RTFETCH.delete(kN)), wait); }
  return ph;                                   // en attendant : l'ancien fichier, déjà dans le téléphone
}
async function rtData0(env, I, ymd) {
  const h = await rtPick(env, I, ymd); if (!h) return null;
  if (typeof h === 'object') { // moteur découpé par régions : seulement celles du trajet, assemblées en un seul horaire
    const want = ZSET.get(I.id); if (typeof window !== 'undefined' && (!want || !want.size)) return ENG.get(I.id) || null; /* v375 : jamais toutes les régions sur le téléphone */
    let zs = Object.keys(h).filter((z) => !want || want.has(z)); if (!zs.length) return null;
    const hs = await Promise.all(zs.map((z) => rtPick(env, I, ymd, z))), mk = 'z:' + I.id + ':' + hs.slice().sort().join(',');
    let pm = lruTouch(rtMem, mk); /* v393 : plusieurs assemblages gardés, LRU */
    if (!pm) { pm = Promise.all(hs.map((x) => rtFile(env, I, x, ymd))).then((L) => { L = L.filter(Boolean); const D = L.length > 1 ? rtMerge(L) : L[0] || null; if (D && D.X) ENG.set(I.id, D); return D; });
      rtMem.set(mk, pm); pm.catch(() => rtMem.delete(mk)); }
    return pm; }
  return rtFile(env, I, h, ymd);
}
async function rtFile(env, I, h, ymd) {
  const PH = typeof window !== 'undefined' && ymd, key = `idx/${I.id}/o/${h}.json` + (PH ? '|' + ymd : ''); let p = lruTouch(rtMem, key); /* v393 : hit = aucun redécodage */
  if (!p) { p = (async () => { if (typeof window !== 'undefined' && window.bdCrumb) window.bdCrumb('moteur : lecture ' + h); if (String(h).includes('@')) { const D = await rtPackFile(env, I, h, ymd); if (D && PH) { D.xk = h; const L = (ENGDAYS.get(I.id) || []).filter((d) => d.xk !== h); /* v393 : autres sources gardées */ /* v344 : garder les 2 morceaux/jours du même flux, sinon relecture en boucle @0/@1 et plantage mémoire (journal 2026-12-21 20 h 09) */ L.push(D); while (L.length > 2) L.shift() /* v386 : 2 jours/morceaux par source */; ENGDAYS.set(I.id, L); engDaysKeep(I.id); } if (D && D.X) ENG.set(I.id, D); return D; } /* v375 : jours × régions */
    const o = await env.BUCKET.get(key.split('|')[0]); if (!o) { ENGERR = I.id + ' : fichier moteur absent (' + h + ')'; return null; } const u = await bytesOf(o);
      if (I.rtv === 2) { let D; try { D = rtDecode(u, PH ? ymd : undefined, PH ? h : undefined); } catch (e) { ENGERR = I.id + ' décodage (' + u.length + ' o) : ' + e.message; throw e; } if (D && PH && D.days) { try { D = rtCompact(D, ymd) || D; } catch (e) { ENGERR = I.id + ' réduction : ' + e.message; } }
      if (D && D.X && D.X.b && !D.X.s) { const BX = await baseX(env, I, D.X.b); if (!BX) return null; D.X = { s: BX.s, r: BX.r, h: BX.h, t: null, tc: D.X.tc, c: null }; D.chg = BX.chg; } /* v5 : arrêts et lignes du fichier commun */
      if (D && PH) { D.xk = h; const L = (ENGDAYS.get(I.id) || []).filter((d) => d.xk === h); L.push(D); while (L.length > 2) L.shift(); ENGDAYS.set(I.id, L); engDaysKeep(I.id); } /* v393 */ if (D && D.X) ENG.set(I.id, D); return D; }
      const a = new Int32Array(u.buffer, u.byteOffset, u.byteLength >> 2);
      const np = a[0], sec = (i) => a.subarray(a[1 + i], i + 1 < np ? a[2 + i] : a.length);
      const c = sec(0); return { nS: c[0], R: c[1], nTr: c[2], rSO: sec(1), rStops: sec(2), rTO: sec(3), tTi: sec(4), tSh: sec(5), rHO: sec(6), tm: sec(7), tmU: 1, srO: sec(8), srR: sec(9), srP: sec(10), trO: sec(11), trTo: sec(12), trSec: sec(13) }; })();
    rtMem.set(key, p); lruPrune(rtMem, typeof window !== 'undefined' ? 12 : 24, key); /* v393 : 6 sources × 2 jours, LRU */ p.catch(() => rtMem.delete(key)); }
  return p;
}
// ---------- Fichier unique de 6 mois : lecture par plages (HTTP Range) de 3 morceaux Brotli : base, courses communes, semaine ----------
/* v498 : décompression Brotli native en flux d'abord (Safari 18.4+, format
   « brotli ») : le pic mémoire temporaire tombe, plus de gros Uint8Array
   intermédiaire du décodeur JS. Repli décodeur JS (brotli.js) si absent ou
   en échec. Blocs BDB1 (v498, morceaux moteur > 512 Ko en clair découpés en
   blocs Brotli indépendants de 256 Ko) : chaque bloc est décompressé en flux
   dans le tampon final préalloué, un seul bloc en vol à la fois. Ancien
   format (un seul flux Brotli) toujours lu. */
let brotliP = null, bdNativeBr = null;
const bdStreamDec = async (u, fmt) => { const r = new Response(new Blob([u]).stream().pipeThrough(new DecompressionStream(fmt))); const rd = r.body.getReader(), chunks = []; let tot = 0;
  for (;;) { const { done, value } = await rd.read(); if (done) break; chunks.push(value); tot += value.length; }
  if (chunks.length === 1) return chunks[0]; const out = new Uint8Array(tot); let o = 0; for (const c of chunks) { out.set(c, o); o += c.length; } return out; };
const bdBlocks = (u) => u.length > 4 && u[0] === 0x42 && u[1] === 0x44 && u[2] === 0x42 && u[3] === 0x31; /* BDB1 */
async function bdUnblocks(u, decOne) { let q = 4; const get = () => { let x = 0, s = 0, b; do { b = u[q++]; x |= (b & 127) << s; s += 7; } while (b & 128); return x >>> 0; };
  const plainLen = get(), n = get(), lens = []; for (let i = 0; i < n; i++) lens.push(get());
  const out = new Uint8Array(plainLen); let o = 0;
  for (const l of lens) { const b = await decOne(u.subarray(q, q + l)); q += l; out.set(b.subarray(0, plainLen - o), o); o += b.length; }
  if (o !== plainLen) throw new Error('blocs BDB1 : ' + o + '/' + plainLen); return out; }
const unbr = async (u, enc) => { if (enc === 'gzip' && !bdBlocks(u)) return bdStreamDec(u, 'gzip');
  const decOne = async (x) => { if (bdNativeBr !== false) { try { const v = await bdStreamDec(x, 'brotli'); bdNativeBr = true; return v; } catch { bdNativeBr = false; } }
    brotliP ||= import('./brotli.js'); return (await brotliP).brotliDecode(x); };
  return bdBlocks(u) ? bdUnblocks(u, decOne) : decOne(u); };
async function rangeOf(env, key, off, len) { if (env.range) return env.range(key, off, len); const o = await env.BUCKET.get(key, { range: { offset: off, length: len } }); return o ? new Uint8Array(await o.arrayBuffer()) : null; }
const PACKMEM = new Map(); // morceaux décompressés gardés : base (arrêts, lignes) et courses communes, un seul fichier à la fois
async function packPart(env, I, HF, name, ol, enc) { const k = I.id + '|' + HF + '|' + name; let p = lruTouch(PACKMEM, k); if (p) return p; /* v393 */
  p = (async () => { const u = await rangeOf(env, `idx/${I.id}/o/${HF}.json`, ol[0], ol[1]); if (!u || u.length !== ol[1]) throw new Error('lecture partielle impossible (' + name + ')'); return unbr(u, enc); })();
  PACKMEM.set(k, p); if (typeof window !== 'undefined') lruPrune(PACKMEM, 8, k); /* v498 : plafond réduit, morceaux jetés après construction ci-dessous */ p.catch(() => PACKMEM.delete(k)); return p; } /* v393 : morceaux de 4 sources */
async function rtPackFile(env, I, h, ymd) {
  const [HF, ks] = String(h).split('@'), k = +ks, P = I.rtPacks && I.rtPacks[HF]; if (!P || !P.w[k]) { ENGERR = I.id + ' : morceau ' + h + ' absent du meta'; return null; }
  const CR = typeof window !== 'undefined' && window.bdCrumb ? window.bdCrumb : () => {};
  CR('moteur : fichier unique ' + HF + ', morceau ' + (k + 1) + '/' + P.w.length);
  // Fichier combiné de la période (base + communes + calendrier + période) : UNE demande directe sur R2
  // au lieu de 4 lectures par plages. Secours : les plages du fichier unique (ancien index, étalement).
  let parts = null;
  const ONE = P.one && P.one[k];
  if (ONE && ONE.h) {
    const names = [['b', ONE.b], ['g', ONE.g], ['w' + k, ONE.w], ['c', ONE.c]];
    if (names.every(([n]) => PACKMEM.has(I.id + '|' + HF + '|' + n))) {
      parts = await Promise.all(names.map(([n]) => PACKMEM.get(I.id + '|' + HF + '|' + n)));
    } else {
      try {
        const o = await env.BUCKET.get(`idx/${I.id}/o/${ONE.h}.json`);
        if (!o) throw new Error('fichier combiné absent');
        const all = new Uint8Array(await o.arrayBuffer());
        parts = await Promise.all(names.map(async ([n, ol]) => {
          if (!ol) return null;
          const u = await unbr(all.subarray(ol[0], ol[0] + ol[1]), P.enc);
          PACKMEM.set(I.id + '|' + HF + '|' + n, Promise.resolve(u));
          return u;
        }));
      } catch (e) { parts = null; }
    }
  }
  let ub, ug, uw, uc;
  if (parts) [ub, ug, uw, uc] = parts;
  else {
    /* v449 : base + communes contiguës lues en UN seul Range déterministe (avant :
       deux demandes séparées si elles arrivaient hors de la fenêtre de regroupement
       du téléphone, moteur doublé sur la capture du 24.12 18 h 58). Semaine et
       calendrier viennent du groupé régional quand il est là, sinon leurs plages. */
    const bg = async () => {
      const kb = I.id + '|' + HF + '|b', kg = I.id + '|' + HF + '|g';
      if (PACKMEM.has(kb) || PACKMEM.has(kg) || !P.b || !P.g) return Promise.all([packPart(env, I, HF, 'b', P.b, P.enc), packPart(env, I, HF, 'g', P.g, P.enc)]);
      const a = Math.min(P.b[0], P.g[0]), z = Math.max(P.b[0] + P.b[1], P.g[0] + P.g[1]);
      if (z - a - P.b[1] - P.g[1] > 262144) return Promise.all([packPart(env, I, HF, 'b', P.b, P.enc), packPart(env, I, HF, 'g', P.g, P.enc)]);
      const whole = await rangeOf(env, `idx/${I.id}/o/${HF}.json`, a, z - a);
      if (!whole || whole.length !== z - a) throw new Error('lecture partielle impossible (base+communes)');
      const dec = async (name, ol) => { const u = await unbr(whole.subarray(ol[0] - a, ol[0] - a + ol[1]), P.enc); PACKMEM.set(I.id + '|' + HF + '|' + name, Promise.resolve(u)); return u; };
      return Promise.all([dec('b', P.b), dec('g', P.g)]);
    };
    [[ub, ug], uw, uc] = await Promise.all([bg(), packPart(env, I, HF, 'w' + k, P.w[k], P.enc), P.c ? packPart(env, I, HF, 'c', P.c, P.enc) : null]);
  }
  // base (arrêts, lignes, directions, changements)
  let BX = lruTouch(BASEMEM, I.id + '|' + HF); if (!BX) { const J = JSON.parse(new TextDecoder().decode(ub)), st = stopRows(J.s); let chg = null; if (J.c) { chg = new Int32Array(st.length); for (const [g, t] of Object.entries(J.c)) chg[+g] = t; } BX = { s: st, r: J.r, h: J.h, chg }; BASEMEM.set(I.id + '|' + HF, BX); if (typeof window !== 'undefined') lruPrune(BASEMEM, 32, I.id + '|' + HF); } /* v393 */
  // morceau de la semaine : liste des courses communes de chaque jour, puis les courses propres à la semaine
  let q = 0; const get = () => { let x = 0, s = 0, b; do { b = uw[q++]; x |= (b & 127) << s; s += 7; } while (b & 128); return x >>> 0; };
  const nd = get(); let keepG = null;
  if (uc) { /* calendrier : courses communes du jour = couples (service, décalage) actifs ce jour-là */
    let C = lruTouch(BASEMEM, I.id + '|' + HF + '|c'); if (!C) { const J = JSON.parse(new TextDecoder().decode(uc)), pb = ub64(J.p), cb = ub64(J.c); C = { d0: J.d0, nd: J.nd, bpp: (J.nd + 7) >> 3, p: J.w === 2 ? new Uint16Array(pb.buffer, 0, pb.length >> 1) : new Uint32Array(pb.buffer, 0, pb.length >> 2), c: cb }; BASEMEM.set(I.id + '|' + HF + '|c', C); }
    const D0 = (y) => Date.UTC(Math.floor(y / 10000), Math.floor(y / 100) % 100 - 1, y % 100), di = Math.round((D0(+ymd) - D0(C.d0)) / 864e5);
    if (di >= 0 && di < C.nd) { const out = []; const by = di >> 3, bit = 1 << (di & 7); for (let i = 0; i < C.p.length; i++) if (C.c[C.p[i] * C.bpp + by] & bit) out.push(i); keepG = Int32Array.from(out); } }
  for (let d = 0; d < nd; d++) { const y = get(), c = get(), a = y === ymd ? new Int32Array(c) : null; let pp = 0; for (let i = 0; i < c; i++) { pp += get(); if (a) a[i] = pp; } if (a) keepG = a; }
  const A = rtDecode(ug, ymd, undefined, keepG || new Int32Array(0)), Bw = rtDecode(uw.subarray(q), ymd);
  const D = rtMergeDay([A, Bw].filter(Boolean), BX);
  /* v498 : morceaux décompressés bruts (base, communes, semaine, calendrier)
     jetés dès le moteur du jour construit : avant, ils restaient en RAM à
     côté du moteur analysé jusqu'à la libération 3 s après calcul (carte
     ouverte : indéfiniment). Relecture locale depuis le cache téléphone
     compressé / sections groupées au calcul suivant, aucun appel R2 ajouté. */
  for (const n of ['b', 'g', 'c', 'w' + k]) PACKMEM.delete(I.id + '|' + HF + '|' + n);
  CR('moteur : prêt (' + D.nTr + ' courses du jour)'); return D;
}
// assemble deux horaires d'un même jour (courses communes + courses de la semaine) : mêmes parcours réunis, courses triées par heure
function rtMergeDay(L, BX) {
  const nS = BX.s.length, groups = new Map();
  for (const D of L) for (let r = 0; r < D.R; r++) { if (D.rTO[r + 1] === D.rTO[r]) continue; const key = D.rStops.subarray(D.rSO[r], D.rSO[r + 1]).join(','); (groups.get(key) || groups.set(key, []).get(key)).push([D, r]); }
  const G = [...groups.values()], R = G.length, rSO = new Int32Array(R + 1), rTO = new Int32Array(R + 1), rHO = new Int32Array(R + 1);
  G.forEach((g, i) => { const [D0, r0] = g[0], n = D0.rSO[r0 + 1] - D0.rSO[r0]; let m = 0; for (const [D, r] of g) m += D.rTO[r + 1] - D.rTO[r]; rSO[i + 1] = rSO[i] + n; rTO[i + 1] = rTO[i] + m; rHO[i + 1] = rHO[i] + n * m * 2; });
  const nTr = rTO[R], rStops = new Int32Array(rSO[R]), tTi = new Int32Array(nTr), tSh = new Int32Array(nTr), tm = new Int16Array(rHO[R]);
  const cn = new Float64Array(nTr), cr = new Uint32Array(nTr), ch = new Uint32Array(nTr), cs = new Int32Array(nTr);
  G.forEach((g, i) => { const [D0, r0] = g[0], n = D0.rSO[r0 + 1] - D0.rSO[r0], n2 = n * 2; rStops.set(D0.rStops.subarray(D0.rSO[r0], D0.rSO[r0 + 1]), rSO[i]);
    const list = []; for (const [D, r] of g) for (let j = 0, m = D.rTO[r + 1] - D.rTO[r]; j < m; j++) list.push([D, r, j, D.tm[D.rHO[r] + j * n2 + 1]]);
    list.sort((a, b) => a[3] - b[3]);
    list.forEach(([D, r, j], jj) => { const gi = D.rTO[r] + j, ni = rTO[i] + jj; tTi[ni] = D.tTi[gi]; tSh[ni] = D.tSh[gi]; tm.set(D.tm.subarray(D.rHO[r] + j * n2, D.rHO[r] + (j + 1) * n2), rHO[i] + jj * n2);
      const x = xT(D, gi); if (x) { cn[ni] = +String(x[0]).replace('#', '') || 0; cr[ni] = x[1]; ch[ni] = x[2]; cs[ni] = x[3] + 1; } }); });
  const trO = new Int32Array(nS + 1), src = new Array(nS); for (let s = 0; s < nS; s++) { const D = L.find((d) => d.trO[s + 1] > d.trO[s]); src[s] = D; trO[s + 1] = trO[s] + (D ? D.trO[s + 1] - D.trO[s] : 0); }
  const trTo = new Int32Array(trO[nS]), trSec = new Int32Array(trO[nS]);
  for (let s = 0; s < nS; s++) { const D = src[s]; if (!D) continue; trTo.set(D.trTo.subarray(D.trO[s], D.trO[s + 1]), trO[s]); trSec.set(D.trSec.subarray(D.trO[s], D.trO[s + 1]), trO[s]); }
  const srO = new Int32Array(nS + 1); for (let i = 0; i < rSO[R]; i++) srO[rStops[i] + 1]++; for (let i = 0; i < nS; i++) srO[i + 1] += srO[i];
  const srR = new Int32Array(rSO[R]), srP = new Int32Array(rSO[R]), fill = srO.slice(0, nS);
  for (let r = 0; r < R; r++) for (let i = rSO[r]; i < rSO[r + 1]; i++) { const o = fill[rStops[i]]++; srR[o] = r; srP[o] = i - rSO[r]; }
  const X = { s: BX.s, r: BX.r, h: BX.h, t: null, tc: { n: cn, r: cr, h: ch, sh: cs, sh1: true }, c: null };
  return { nS, R, nTr, rSO, rStops, rTO, tTi, tSh, rHO, tm, tmU: 60, srO, srR, srP, trO, trTo, trSec, days: null, gmap: null, X, chg: BX.chg };
}
function rtRaptor(D, starts, targets, t0s, K = 7) {
  const INF = 0x3fffffff, nS = D.nS, best = new Int32Array(nS).fill(INF), taus = [], par = [], ON = D.on || null, CHG = D.chg || null;
  let tau = new Int32Array(nS).fill(INF), pr = { k: new Int8Array(nS), a: new Int32Array(nS), b: new Int32Array(nS), c: new Int32Array(nS), d: new Int32Array(nS) };
  let marked = [];
  for (const [g, w] of starts) { const t = t0s + w; if (t < tau[g]) { tau[g] = t; best[g] = t; pr.k[g] = 1; marked.push(g); } }
  taus.push(tau); par.push(pr);
  let bestT = INF; const destT = () => { let m = INF; for (const [g, w] of targets) { const v = best[g]; if (v < INF && v + w < m) m = v + w; } return m; };
  for (let k = 1; k <= K && marked.length; k++) {
    if (bestT < INF && k > 1 && marked.every((s) => best[s] >= bestT)) break; /* v394 : plus rien ne peut améliorer l'arrivée trouvée */
    const prev = taus[k - 1], cur = prev.slice(), P = { k: new Int8Array(nS), a: new Int32Array(nS), b: new Int32Array(nS), c: new Int32Array(nS), d: new Int32Array(nS) };
    const Q = new Map();
    for (const s of new Set(marked)) for (let o = D.srO[s]; o < D.srO[s + 1]; o++) { const r = D.srR[o], p = D.srP[o], q = Q.get(r); if (q === undefined || p < q) Q.set(r, p); }
    const nm = []; const MINCH = k > 1 ? 60 : 0, pr0k = par[k - 1].k; // comment on est arrivé à chaque arrêt au tour précédent
    for (const [r, p0] of Q) {
      const so = D.rSO[r], n = D.rSO[r + 1] - so, to = D.rTO[r], m = D.rTO[r + 1] - to, ho = D.rHO[r];
      let j = -1, bp = -1, bs = -1;
      for (let p = p0; p < n; p++) {
        const s = D.rStops[so + p];
        if (j >= 0) { const arr = D.tmU*D.tm[ho + (j * n + p) * 2]; if (arr < best[s] && arr < bestT) { cur[s] = arr; best[s] = arr; P.k[s] = 2; P.a[s] = r; P.b[s] = j; P.c[s] = bp; P.d[s] = bs; nm.push(s); } }
        const need = prev[s]; if (need >= INF) continue;
        const nd = need + (k > 1 && pr0k[s] === 2 && CHG ? Math.max(MINCH, CHG[s]) : MINCH); // descendu d'un véhicule ici : temps de changement officiel de la gare
        if (j >= 0 && D.tmU*D.tm[ho + (j * n + p) * 2 + 1] < nd) continue; // la course actuelle part avant qu'on soit là : rien de mieux
        let lo = 0, hi = j >= 0 ? j : m; // plus tôt possible (courses triées par heure)
        while (lo < hi) { const mid = (lo + hi) >> 1; if (D.tmU*D.tm[ho + (mid * n + p) * 2 + 1] >= nd) hi = mid; else lo = mid + 1; }
        if (ON) { const lim = j >= 0 ? j : m; while (lo < lim && !(ON[(to + lo) >> 3] & (1 << ((to + lo) & 7)))) lo++; } // course qui ne roule pas ce jour-là
        if (lo < (j >= 0 ? j : m) && D.tmU*D.tm[ho + (lo * n + p) * 2 + 1] >= nd) { j = lo; bp = p; bs = s; }
      }
    }
    // correspondances à pied
    const nm2 = [];
    for (const s of nm) for (let e = D.trO[s]; e < D.trO[s + 1]; e++) { const s2 = D.trTo[e], t2 = cur[s] + D.trSec[e]; if (t2 < best[s2] && t2 < bestT) { cur[s2] = t2; best[s2] = t2; P.k[s2] = 3; P.a[s2] = s; nm2.push(s2); } }
    taus.push(cur); par.push(P); bestT = destT(); marked = nm.concat(nm2);
  }
  // meilleur résultat : arrivée la plus tôt, puis le moins de correspondances
  let bk = -1, bg = -1, bt = INF;
  for (let k = 1; k < taus.length; k++) for (const [g, w] of targets) { const v = taus[k][g]; if (v < INF && v + w < bt) { bt = v + w; bk = k; bg = g; } }
  if (bk < 0) return null;
  const chain = []; let k = bk, s = bg;
  for (let guard = 0; guard < 60 && k > 0; guard++) { while (k > 0 && !par[k].k[s]) k--; if (k <= 0) break; const P = par[k];
    if (P.k[s] === 3) { chain.unshift({ walk: true, from: P.a[s], to: s }); s = P.a[s]; continue; }
    if (P.k[s] === 2) { chain.unshift({ r: P.a[s], j: P.b[s], bp: P.c[s], ap: null, to: s, from: P.d[s] }); s = P.d[s]; k--; continue; }
    return null; }
  return { chain, dest: bg, arr: bt, origin: s };
}
async function fastPlan(env, from, to, origins, dests, t0, win, n, dbg, relaxWalk) {
  const I = origins[0]?.I; if (!I || !I.rt) return null;
  const ymd = localYmd(I.tz, t0), D = await rtData(env, I, ymd); if (!D) return null;
  const base = dayBase(I.tz, ymd), starts = [], targets = [];
  for (const o of origins) if (o.I === I) starts.push([o.g, o.d ? walkSec(o.d) : 0]);
  for (const d of dests.values()) if (d.I === I) targets.push([d.g, walkSec(d.d || 0)]);
  if (!starts.length || !targets.length) return null;
  const T0 = Date.now(), out = [], found = [];
  const oByG = new Map(origins.filter((o) => o.I === I).map((o) => [o.g, o])), dByG = new Map([...dests.values()].filter((d) => d.I === I).map((d) => [d.g, d]));
  // 1) calcul de tous les trajets (en mémoire, sans lire de fichier) ; si la période passe minuit, suite avec l'horaire du lendemain
  const W0 = new Map(starts.map(([g, w]) => [g, w])); // temps de marche jusqu'à chaque arrêt de départ
  const scan = (D, ymd, base) => { let ts = Math.max(0, Math.round((t0 - base) / 1000)); const lim = (t0 - base) / 1000 + win / 1000;
    for (let k = found.length; k < Math.max(1, n) && ts < lim && Date.now() - T0 < 8e3; k++) { /* v394 : n borné par l'app (6) */
      const r = rtRaptor(D, relaxWalk ? starts.map(([g]) => [g, 0]) : starts, targets, ts); /* marche non déduite : départ inattrapable calculé, affichage grisé */ if (!r || !r.chain.length) break;
      const segs = []; let ok = true;
      for (const c of r.chain) { if (c.walk) continue;
        const so = D.rSO[c.r], nn = D.rSO[c.r + 1] - so; let ap = -1; for (let p = c.bp + 1; p < nn; p++) if (D.rStops[so + p] === c.to) { ap = p; break; }
        if (ap < 0) { ok = false; break; }
        const gi = D.rTO[c.r] + c.j; segs.push({ c, ap, ti: D.tTi[gi], tymd: D.tSh[gi] ? addDays(ymd, -D.tSh[gi] / 86400) : ymd, dep: D.tmU*D.tm[D.rHO[c.r] + (c.j * nn + c.bp) * 2 + 1], ms: base + D.tmU*D.tm[D.rHO[c.r] + (c.j * nn + c.bp) * 2 + 1] * 1000 }); }
      if (!ok || !segs.length) { ts += 120; k--; continue; }
      if (segs[0].dep > lim) break;
      if (!found.some((f) => f.segs[0].ti === segs[0].ti && f.segs[0].tymd === segs[0].tymd)) found.push({ r, segs }); else k--;
      ts = Math.max(ts + 60, segs[0].dep - (W0.get(segs[0].c.from) || 0) + 60); // départ de chez toi (marche comprise) + 1 min : un bus plus loin mais attrapable (ex. 20 à Sierne) n'est plus sauté
    } };
  scan(D, ymd, base);
  const ymd2 = addDays(ymd, 1), base2 = dayBase(I.tz, ymd2);
  if (found.length < Math.max(1, n) && t0 + win > base2) { const D2 = await rtData(env, I, ymd2).catch(() => null); if (D2) scan(D2, ymd2, base2); } // après minuit : courses du lendemain (ex. 00:20)
  // Tous les départs : chaque départ de chaque ligne à l'arrêt le plus proche (pour cette ligne) qui mène à la destination
  if (n > 1 && found.length < Math.max(1, n) + 3) { const lim = /* v394 : sous-calcul à 1 trajet = pas de vérifications supplémentaires */ (t0 - base) / 1000 + win / 1000, t0s = (t0 - base) / 1000, best = new Map(); // parcours (route) → arrêt de départ le plus proche
    for (const [g, w] of starts) for (let o = D.srO[g]; o < D.srO[g + 1]; o++) { const r = D.srR[o], p = D.srP[o]; if (p >= D.rSO[r + 1] - D.rSO[r] - 1) continue; const b = best.get(r); if (!b || w < b.w) best.set(r, { g, w, p }); }
    const ev = [], ON = D.on || null;
    for (const [r, { g, w, p }] of best) { const so = D.rSO[r], nn = D.rSO[r + 1] - so, ho = D.rHO[r];
      for (let j = 0, m = D.rTO[r + 1] - D.rTO[r]; j < m; j++) { const gi = D.rTO[r] + j; if (ON && !(ON[gi >> 3] & (1 << (gi & 7)))) continue;
        const dep = D.tmU*D.tm[ho + (j * nn + p) * 2 + 1]; if (dep >= t0s && dep <= lim) ev.push({ r, j, g, w, dep, gi }); } }
    ev.sort((x, y) => x.dep - y.dep);
    let tries = 0;
    for (const e of ev) { if (tries > 8 || Date.now() - T0 > 2500) break; // allégé : 8 vérifications au plus (v394 : budget resserré)
      if (found.some((f) => f.segs[0].ti === D.tTi[e.gi] && f.segs[0].c.from === e.g)) continue;
      tries++; const rr = rtRaptor(D, [[e.g, 0]], targets, e.dep, 4); if (!rr || !rr.chain.length) continue;
      const c0 = rr.chain.find((c) => !c.walk); if (!c0 || c0.r !== e.r || c0.j !== e.j) continue; // ce départ ne mène pas (au mieux) à la destination
      const segs = []; let ok = true;
      for (const c of rr.chain) { if (c.walk) continue; const so = D.rSO[c.r], nn = D.rSO[c.r + 1] - so; let ap = -1; for (let p = c.bp + 1; p < nn; p++) if (D.rStops[so + p] === c.to) { ap = p; break; }
        if (ap < 0) { ok = false; break; } const gi = D.rTO[c.r] + c.j, dep = D.tmU*D.tm[D.rHO[c.r] + (c.j * nn + c.bp) * 2 + 1];
        segs.push({ c, ap, ti: D.tTi[gi], tymd: D.tSh[gi] ? addDays(ymd, -D.tSh[gi] / 86400) : ymd, dep, ms: base + dep * 1000 }); }
      if (ok && segs.length && !found.some((f) => f.segs[0].ti === segs[0].ti && f.segs[0].tymd === segs[0].tymd)) found.push({ r: rr, segs }); } }
  found.sort((x, y) => x.segs[0].ms - y.segs[0].ms);
  // 2) fichiers d'affichage (courses, temps réel) chargés tous en même temps, puis trajets construits en parallèle
  await Promise.all([...new Set(found.flatMap((f) => f.segs.map((x) => x.ti)))].map((ti) => trip(env, I, ti).catch(() => null)));
  const built = await Promise.all(found.map(async ({ r, segs }) => {
    const tl = await Promise.all(segs.map((x) => transitLeg(env, I, x.ti, x.tymd, x.c.bp, x.ap)));
    if (tl.some((l) => !l || l.from.cancelled)) return null; // course introuvable (autre jour) ou supprimée : parcours écarté
    const legs = []; let prevTo = null;
    tl.forEach((leg, i) => {
      if (i === 0) { const o = oByG.get(segs[0].c.from); if (o && o.d > 30) legs.push(walkLeg(from, { ...leg.from }, +new Date(leg.startTime) - walkSec(o.d) * 1000)); }
      if (prevTo && km(prevTo, leg.from) * 1000 > 30) legs.push(walkLeg({ ...prevTo }, { ...leg.from }, +new Date(prevTo.arrival)));
      legs.push(leg); prevTo = { ...leg.to, arrival: leg.endTime }; });
    if (prevTo && km(prevTo, to) * 1000 > 30) legs.push(walkLeg({ ...prevTo }, to, +new Date(prevTo.arrival))); /* v456 : arrivée à l'arrêt cible par correspondance à pied (Prague 24.12 20 h 31 : métro Staroměstská → arrêt le plus proche Staroměstské náměstí, plus desservi le soir) : marche finale matérialisée, sinon le filtre « arrêt le plus proche » rejetait tous les parcours calculés */
    const st = legs[0].startTime, en = legs.at(-1).endTime;
    return { duration: Math.round((new Date(en) - new Date(st)) / 1000), startTime: st, endTime: en, transfers: Math.max(0, tl.length - 1), legs }; }));
  for (const b of built) if (b) out.push(b);
  dbg.fastMs = Date.now() - T0;
  return out;
}
const TENT = new WeakMap();
async function raptor(env, from, to, origins, dests, t0, _a, relaxWalk, dbg = {}, maxTransfers = 8, BUDGET = 25e3) {
  const tStart = Date.now(); // au-delà de 25 s, on garde le meilleur trajet déjà trouvé
  const MIN_TR = 120e3, V = 40; // 40 m/s ≈ 144 km/h : borne de vitesse pour élaguer
  const lb = (s, t) => t + (km({ lat: s[2], lon: s[3] }, to) * 1000 / V) * 1000;
  const lab = new Map(); let marked = [], best = null, bestT = Infinity;
  const tryDest = (key, t) => { const d = dests.get(key); if (!d) return; const at = t + walkSec(d.d) * 1000; if (at < bestT) { bestT = at; best = { key, d }; } };
  for (const o of origins) {
    const key = o.I.id + '|' + o.g, t = t0 + (relaxWalk ? 0 : o.d ? walkSec(o.d) * 1000 : 0);
    lab.set(key, { t, I: o.I, g: o.g, k: o.k, s: o.s, par: { kind: 'start', d: o.d || 0 } }); marked.push(key); tryDest(key, t);
  }
  dbg.rounds = []; 
  let foundAt = -1;
  for (let round = 0; round <= maxTransfers && marked.length && Date.now() - tStart < BUDGET; round++) {
    if (best && foundAt < 0) foundAt = round;
    if (foundAt >= 0 && round > foundAt) break; // trajet trouvé : une seule étape de plus pour l'améliorer
    dbg.rounds.push({ marked: marked.length, ms: Date.now() - tStart });
    // les arrêts les plus prometteurs d'abord (heure d'arrivée + distance restante)
    // De proche en proche : on repart des arrêts d'arrivée les plus proches de la destination
    // Les gares (arrêts desservis par des trains) passent devant : c'est là qu'on change pour aller loin
    marked = [...new Set(marked)].filter((k) => lb(lab.get(k).s, lab.get(k).t) < bestT);
    // Gare : reconnue sans téléchargement (nom « gare / Bahnhof / stazione / station » ou voie numérotée)
    const railStop = new Map(marked.map((k) => { const s = lab.get(k).s; return [k, /\b(gare|bahnhof|stazione|station|hbf|bf)\b/i.test(s[1] || '') || /^\d{1,2}[A-H]?$/.test(String(s[4] || ''))]; }));
    const score = (k) => lb(lab.get(k).s, lab.get(k).t) - (railStop.get(k) ? 40 * 60e3 : 0);
    marked.sort((a, b) => score(a) - score(b));
    // moitié « plus tôt », moitié « plus près de l'arrivée » : sinon les arrêts proches du départ évincent la gare d'arrivée (ex. Sion)
    { const dist = (k) => { const x = lab.get(k).s; return km({ lat: x[2], lon: x[3] }, to); };
      const near = [...marked].sort((a, b) => dist(a) - dist(b)).slice(0, 20);
      const rails = marked.filter((k) => railStop.get(k)).slice(0, 20); // gares toujours gardées (ex. Genève pour un TGV vers Paris)
      marked = [...new Set([...near, ...rails, ...marked.slice(0, 25)])]; } // moins d'arrêts examinés par étape (avant 30 + 25 + 40)
    const trips = new Map(), next = [];
    const depLists = await pmap(marked, (key) => { const L = lab.get(key), ready = L.t + (L.par.kind === 'start' ? 0 : MIN_TR); return departures(env, { I: L.I, g: L.g, k: L.k }, ready, ready + (railStop.get(key) ? 100 : 45) * 60e3); }); // gares : 2 h 30 (trains longue distance peu fréquents)
    for (const [mi, key] of marked.entries()) {
      const L = lab.get(key), deps = depLists[mi];
      // Comme RAPTOR : à chaque arrêt, seule la première course de chaque ligne et direction compte
      const perRoute = new Set();
      for (const x of deps) {
        const rk = L.I.id + '|' + x.e[4] + '|' + x.e[5]; if (perRoute.has(rk)) continue; perRoute.add(rk);
        const tk = L.I.id + '|' + x.e[1] + '|' + x.ymd, cur = trips.get(tk);
        if (!cur || x.e[2] < cur.bp) trips.set(tk, { I: L.I, ti: x.e[1], ymd: x.ymd, bp: x.e[2], from: key, ty: x.T?.r?.[x.e[4]]?.[2] });
      }
    }
    const isRailTr = (tr) => { const ty = tr.ty; return ty === 2 || (ty >= 100 && ty < 200); };
    // ordre : trains d'abord, puis courses montées aux arrêts les plus prometteurs ; jusqu'à 400 courses par étape
    const rank = new Map(marked.map((k, i) => [k, i]));
    const trList = [...trips.values()].sort((a, b) => (isRailTr(b) - isRailTr(a)) || ((rank.get(a.from) ?? 1e9) - (rank.get(b.from) ?? 1e9))).slice(0, 80); // (avant 120) format 9 : courses d'une ligne dans le même fichier → on peut en suivre plus pour le même coût dbg.rounds.at(-1).trips = trips.size; dbg.rounds.at(-1).rail = trList.filter(isRailTr).length;
    const loaded_ = null; const loaded = await pmap(trList, (tr) => trip(env, tr.I, tr.ti).catch(() => null));
    for (const [ti_, tr] of trList.entries()) {
      const t = loaded[ti_]; if (!t) continue;
      const base = dayBase(tr.I.tz, tr.ymd), st = t.tr[4], sb = t.B.s[st[tr.bp][0]];
      const dBoard = sb ? km({ lat: sb[2], lon: sb[3] }, to) : Infinity;
      // course qui dessert un arrêt d'arrivée plus loin : on la termine directement (aucune élagage)
      const rr = _a && _a.get(tr.I.id + '|' + tr.ti + '|' + tr.ymd); if (rr) dbg.seen = (dbg.seen || 0) + 1;
      if (rr && rr.pos > tr.bp && st[rr.pos]) {
        const g = st[rr.pos][0], s = t.B.s[g], at = base + st[rr.pos][1] * 1000, key = tr.I.id + '|' + g, cur = lab.get(key);
        if (s && (!cur || at < cur.t)) { lab.set(key, { t: at, I: tr.I, g, k: s[5], s, par: { kind: 'trip', I: tr.I, ti: tr.ti, ymd: tr.ymd, bp: tr.bp, ap: rr.pos, from: tr.from } }); }
        const L2 = lab.get(key), fin = L2.t + walkSec(rr.d.d) * 1000;
        if (fin < bestT) { bestT = fin; best = { key, d: rr.d }; }
      }
      for (let p = tr.bp + 1; p < st.length; p++) {
        const g = st[p][0], s = t.B.s[g]; if (!s) continue;
        const at = base + st[p][1] * 1000, key = tr.I.id + '|' + g, cur = lab.get(key);
        if (at >= bestT || lb(s, at) >= bestT) continue;
        // on ne descend pas là où la ligne éloigne nettement de la destination
        if (!dests.has(key) && km({ lat: s[2], lon: s[3] }, to) > dBoard * 1.1 + 3) continue; // pas de détour vers l'opposé
        if (!cur || at < cur.t) {
          lab.set(key, { t: at, I: tr.I, g, k: s[5], s, par: { kind: 'trip', I: tr.I, ti: tr.ti, ymd: tr.ymd, bp: tr.bp, ap: p, from: tr.from } });
          next.push(key); tryDest(key, at);
        }
      }
    }
    // Correspondances à pied (moins de 250 m, même dalle)
    // Correspondances à pied (moins de 250 m, y compris dans la dalle voisine)
    const nx = [...new Set(next)].filter((k) => { const L = lab.get(k); return lb(L.s, L.t) < bestT; });
    // toutes les sources installées : on peut changer d'horaire à pied (ex. horaire officiel ↔ autre source)
    const allI = (await infos(env)).filter((J) => !ACTIVE || ACTIVE.has(J.id));
    const nTiles = await pmap(nx, async (key) => { const L = lab.get(key), p = { lat: L.s[2], lon: L.s[3] };
      return (await Promise.all(allI.map((J) => Promise.all(tilesAround(J, p, 400).map(async (k) => [k, await tile(env, J, k).catch(() => null), J]))))).flat(); });
    for (const [ni, key] of nx.entries()) {
      const L = lab.get(key); if (lb(L.s, L.t) >= bestT) continue; // arrêt qui ne peut plus battre le meilleur trajet : pas de correspondance à pied
      const la = L.s[2], lo = L.s[3], dLa = 0.0037, dLo = 0.0037 / Math.cos(la * Math.PI / 180); // ≈ 400 m : tri rapide avant le calcul exact
      for (const [k, T, J] of nTiles[ni]) { if (!T) continue;
        let ent = TENT.get(T); if (!ent) { ent = Object.entries(T.s); TENT.set(T, ent); } // liste des arrêts de la dalle préparée une seule fois
        for (const [g2, s2] of ent) {
          if (Math.abs(s2[2] - la) > dLa || Math.abs(s2[3] - lo) > dLo) continue;
          const d = km({ lat: la, lon: lo }, { lat: s2[2], lon: s2[3] }) * 1000; if (d > 400 || (J.id === L.I.id && +g2 === L.g)) continue;
          const k2 = J.id + '|' + g2, at = L.t + walkSec(d) * 1000, cur = lab.get(k2);
          if (!cur || at < cur.t) { lab.set(k2, { t: at, I: J, g: +g2, k, s: s2, par: { kind: 'walk', from: key, d } }); next.push(k2); tryDest(k2, at); }
        }
      }
    }
    marked = next;
  }
  dbg.labels = lab.size; dbg.found = !!best; dbg.ms = Date.now() - tStart; dbg.budget = BUDGET; dbg.v = 'att60';
  if (!best) return null;
  // Reconstitution du trajet
  const chain = []; for (let k = best.key; k; ) { const L = lab.get(k); chain.unshift({ key: k, L }); if (L.par.kind === 'start') break; k = L.par.from; }
  const legs = []; let prevTo = null;
  const first = chain[0].L;
  for (const { L } of chain) {
    if (L.par.kind === 'trip') {
      const leg = await transitLeg(env, L.par.I, L.par.ti, L.par.ymd, L.par.bp, L.par.ap);
      if (!leg || leg.from.cancelled) return null;
      if (!legs.length && first.par.d > 30) legs.push(walkLeg(from, { ...leg.from }, +new Date(leg.startTime) - walkSec(first.par.d) * 1000));
      if (prevTo && km(prevTo, leg.from) * 1000 > 30) legs.push(walkLeg({ ...prevTo }, { ...leg.from }, +new Date(prevTo.arrival)));
      legs.push(leg); prevTo = leg.to;
    }
  }
  if (!legs.length) return null;
  if (prevTo && km(prevTo, to) * 1000 > 30) legs.push(walkLeg({ ...prevTo }, to, +new Date(prevTo.arrival))); /* v456 : idem moteur classique, arrivée à pied à l'arrêt cible */
  const tl = legs.filter((l) => l.mode !== 'WALK');
  const st = legs[0].startTime, en = legs[legs.length - 1].endTime;
  return { duration: Math.round((new Date(en) - new Date(st)) / 1000), startTime: st, endTime: en, transfers: Math.max(0, tl.length - 1), legs };
}

async function stoptimes(env, q) {
  const t0 = +new Date(q.get('time') || Date.now()), n = Math.min(+q.get('n') || 20, 100);
  { const st = String(q.get('stopId') || ''), I0 = (await infos(env)).find((x) => st.startsWith(x.id + '_') || st.startsWith(x.id + '|') || st.startsWith(x.id + ':')); if (I0 && I0.rt && I0.rt[localYmd(I0.tz, t0)] && !supersededToday(await infos(env), I0)) await rtData(env, I0, localYmd(I0.tz, t0)).catch(() => null); else if (q.get('center')) { const [la, lo] = q.get('center').split(',').map(Number); if (isFinite(la) && isFinite(lo)) await engineLoad(env, t0, [{ lat: la, lon: lo }]); } }
  let refs = [];
  if (q.get('stopId')) { const p = await parsePlace(env, q.get('stopId')); if (p?.ref) refs = [p.ref]; }
  else if (q.get('center')) { const [la, lo] = q.get('center').split(',').map(Number); refs = await nearStops(env, { lat: la, lon: lo }, +q.get('radius') || 100, 10); }
  const all = [];
  for (const r of refs) for (const d of await departures(env, r, t0 - 120e3, t0 + 4 * 3600e3)) all.push({ ...d, I: r.I });
  all.sort((a, b) => a.ms - b.ms);
  const out = [];
  for (const d of all.slice(0, n)) {
    const [, ti, pos] = d.e, t = await trip(env, d.I, ti); if (!t) continue;
    const leg = await transitLeg(env, d.I, ti, d.ymd, pos, t.tr[4].length - 1); if (!leg) continue;
    out.push({ place: leg.from, mode: leg.mode, realTime: leg.realTime, headsign: leg.headsign, routeShortName: leg.routeShortName, displayName: leg.displayName,
      routeColor: leg.routeColor, routeTextColor: leg.routeTextColor, agencyName: leg.agencyName, tripId: leg.tripId, cancelled: !!leg.from.cancelled });
  }
  return json({ stopTimes: out });
}

async function tripEp(env, q) {
  const [id, ti, ymd] = String(q.get('tripId') || '').split('|');
  const I = await info(env, id); if (!I || ti == null) return json({ error: 'course inconnue' }, 404);
  if (I.rt && I.rt[+ymd]) { if (supersededToday(await infos(env), I)) releaseMem(); await rtData(env, I, +ymd).catch(() => null); } /* ancien horaire : on libère d'abord l'autre moteur */
  const t = await trip(env, I, +ti); if (!t?.tr) return json({ error: 'course inconnue' }, 404);
  const leg = await transitLeg(env, I, +ti, +ymd, 0, t.tr[4].length - 1, 15000); if (!leg) return json({ error: 'course inconnue' }, 404); /* v526 : /trip attend le flux (carte, véhicule) au lieu de l'horaire prévu après 600 ms */
  return json({ duration: leg.duration, startTime: leg.startTime, endTime: leg.endTime, transfers: 0, legs: [leg] });
}

// Véhicules en circulation dans une zone : position déduite des horaires en temps réel (GTFS-RT TripUpdates)
async function mapTrips(env, q) {
  const [a, b] = [q.get('min'), q.get('max')].map((s) => String(s || '').split(',').map(Number));
  const la0 = Math.min(a[0], b[0]), la1 = Math.max(a[0], b[0]), lo0 = Math.min(a[1], b[1]), lo1 = Math.max(a[1], b[1]);
  const now = +new Date(q.get('startTime') || Date.now()), t1 = +new Date(q.get('endTime') || now + 60e3);
  const out = [], seen = new Set();
  await engineLoad(env, Date.now(), [{ lat: (la0 + la1) / 2, lon: (lo0 + lo1) / 2 }]);
  for (const I of await infos(env)) {
    const cands = [], E = ENG.get(I.id);
    const addDeps = async (ref) => {
      // courses passées à cet arrêt depuis 40 min (elles peuvent être en retard) ou qui y arrivent bientôt
      for (const d of await departures(env, ref, now - 40 * 60e3, t1 + 10 * 60e3, true)) {
        const key = I.id + '|' + d.e[1] + '|' + d.ymd; if (seen.has(key)) continue; seen.add(key); cands.push(d);
      }
    };
    if (E && E.X) { /* v530 : moteur chargé = véhicules déduits des courses du moteur.
       Avant, cette branche renvoyait les arrêts de la zone et sautait les courses :
       « Où suis-je ? » ne détectait donc aucun véhicule. */
      const c = { lat: (la0 + la1) / 2, lon: (lo0 + lo1) / 2 }, rad = km(c, { lat: la1, lon: lo1 }) * 1000;
      if (rad > 15000) continue;
      const refs = engineNear(E, c, rad).filter((x) => x.s[2] >= la0 && x.s[2] <= la1 && x.s[3] >= lo0 && x.s[3] <= lo1).sort((a, b) => a.d - b.d).slice(0, 120);
      for (const x of refs) await addDeps({ I, g: x.g, k: x.s[5], s: x.s });
    } else {
      const g = I.grid || 10, keys = [];
      for (let x = Math.floor(la0 * g); x <= Math.floor(la1 * g); x++) for (let y = Math.floor(lo0 * g); y <= Math.floor(lo1 * g); y++) { const k = x + '_' + y; if (I.tileSet.has(k)) keys.push(k); }
      for (const k of keys.slice(0, 12)) {
        const T = await tile(env, I, k); if (!T) continue;
        for (const [gi, st] of Object.entries(T.s)) {
          if (st[2] < la0 || st[2] > la1 || st[3] < lo0 || st[3] > lo1) continue;
          await addDeps({ I, g: +gi, k });
        }
      }
    }
    const rt = await realtime(env, I.country);
    for (const d of cands.slice(0, 80)) {
      const T1 = await trip(env, I, d.e[1]); if (!T1) continue; const { tr, B } = T1, st = tr[4], base = dayBase(I.tz, d.ymd);
      const live = applyRt(rtFor(rt, tr, st, base, B), st, base, B), L = live.stops;
      for (let j = 0; j + 1 < st.length; j++) {
        if (L[j].cancelled) continue;
        if (!(L[j].d <= t1 && L[j + 1].a >= now)) continue;
        const r = B.r[tr[1]] || ['', '', 3, '', '', ''], A = B.s[st[j][0]], Z = B.s[st[j + 1][0]];
        const shp = await legShape(env, I, tr, r, B, j, j + 1);
        out.push({ trips: [{ tripId: `${I.id}|${d.e[1]}|${d.ymd}`, routeShortName: r[0] || r[1] }], routeShortName: r[0] || r[1], mode: modeOf(r[2]),
          routeColor: r[3] || undefined, realTime: live.rt,
          from: { name: A[1], lat: A[2], lon: A[3], stopId: sid(I, st[j][0], A[5]) }, to: { name: Z[1], lat: Z[2], lon: Z[3], stopId: sid(I, st[j + 1][0], Z[5]) },
          departure: iso(L[j].d), arrival: iso(L[j + 1].a), scheduledDeparture: iso(base + st[j][2] * 1000), scheduledArrival: iso(base + st[j + 1][1] * 1000),
          polyline: encPoly(shp || [[A[3], A[2]], [Z[3], Z[2]]]) });
        break;
      }
      if (out.length >= 150) break;
    }
  }
  return json(out);
}
async function mapStops(env, q) {
  const [a, b] = [q.get('min'), q.get('max')].map((s) => String(s || '').split(',').map(Number));
  const la0 = Math.min(a[0], b[0]), la1 = Math.max(a[0], b[0]), lo0 = Math.min(a[1], b[1]), lo1 = Math.max(a[1], b[1]), out = [];
  for (const I of await infos(env)) {
    const g = I.grid || 10, keys = [];
    for (let x = Math.floor(la0 * g); x <= Math.floor(la1 * g); x++) for (let y = Math.floor(lo0 * g); y <= Math.floor(lo1 * g); y++) { const k = x + '_' + y; if (I.tileSet.has(k)) keys.push(k); }
    for (const k of keys.slice(0, 30)) {
      const T = await tile(env, I, k); if (!T) continue;
      for (const [gi, s] of Object.entries(T.s)) if (s[2] >= la0 && s[2] <= la1 && s[3] >= lo0 && s[3] <= lo1 && out.length < 800) out.push({ name: s[1], stopId: sid(I, gi, k), lat: s[2], lon: s[3], track: s[4] || undefined });
    }
  }
  return json(out);
}

// Arrêts proches d'un point (la recherche par nom se fait dans l'app via OpenStreetMap)
async function reverse(env, q) {
  const [la, lo] = String(q.get('place') || '').split(',').map(Number);
  if (!Number.isFinite(la)) return json([]);
  return json((await nearStops(env, { lat: la, lon: lo }, 1500, 10)).map((r) => ({ type: 'STOP', id: sid(r.I, r.g, r.k), name: r.s[1], lat: r.s[2], lon: r.s[3] })));
}

// Préchauffage : index et temps réel chargés dès l'ouverture de l'app
// Fichiers d'index encore utilisés par les sources installées (pour le nettoyage du cache du téléphone)
// Type de chaque fichier d'index (affiché dans Paramètres)
export async function kindsOf(env) {
  const K = new Map();
  for (const I of await infos(env)) { if (I.h) for (const [k, m] of Object.entries(I.h)) for (const h of Object.values(m || {})) K.set(`idx/${I.id}/o/${h}.json`, k);
    for (const h of rtHashes(I)) K.set(`idx/${I.id}/o/${h}.json`, 'moteur'); }
  return K;
}
export async function usedIndex(env) {
  const ids = (await config(env)).filter((f) => f.kind === 'static').map((f) => f.id), used = new Set(), ok = new Set();
  for (const id of ids) { const I = await info(env, id).catch(() => null); if (!I || !I.h) continue; ok.add(id);
    for (const m of Object.values(I.h)) for (const h of Object.values(m || {})) used.add(`idx/${id}/o/${h}.json`);
    for (const h of rtHashes(I)) used.add(`idx/${id}/o/${h}.json`); // fichiers du moteur (nouveau et ancien pendant le déploiement)
    }
  return { ids: new Set(ids), ok, used };
}
// Préchargement léger à l'ouverture de l'app : index des sources, zones d'arrêts et départs autour de la dernière position,
// et temps réel en arrière-plan → la première recherche n'attend presque plus le réseau
// v399 : fichiers gardés compressés sur le téléphone (Cache Storage, durée Sources),
// décompressés en RAM seulement pour le calcul, puis tout le cache mémoire vidé
// 3 s après la fin du calcul (releaseMem(), moteurs du jour compris ; plus de
// délai de 75 s). Le cache persistant compressé n'est jamais touché : pagination
// et recalcul suivant redécompressent localement, sans aucun appel R2 en plus.
export function memStats() { let eng = 0, days = 0;
  for (const L of ENGDAYS.values()) for (const D of L) { days++; for (const k of ['rSO', 'rStops', 'rTO', 'tTi', 'tSh', 'rHO', 'tm', 'trO', 'trTo', 'trSec', 'srO', 'srR', 'srP']) eng += D[k]?.byteLength || 0; eng += (D.X?.tc?.n?.byteLength || 0) + (D.X?.tc?.r?.byteLength || 0) + (D.X?.tc?.h?.byteLength || 0) + (D.X?.tc?.sh?.byteLength || 0); }
  return { pack: PACKMEM.size, base: BASEMEM.size, x: XMEM.size, rt: rtMem.size, rtFeeds: mem.rt.size, infos: mem.infos.size, sources: ENG.size, days, engBytes: eng, depBytes: depTotal, tiles: mem.tiles.size, pf: pfCache.size }; } /* v513 : mémoire en direct */
export function releaseParts() { try { PACKMEM.clear(); mem.geoSh.clear(); mem.shapes.clear(); mem.tiles.clear(); tileW.clear(); tileTotal = 0; mem.buckets.clear(); mem.months.clear(); mem.nb.clear(); pfCache.clear(); depMem.clear(); depTotal = 0; } catch {} }
export function rtGapMs() { return mem.rtGap || 600e3; } /* v526 : intervalle temps réel Sources, pour ne relire le flux qu'à cette cadence sur la carte */
export function releaseMem() { try { releaseParts(); XMEM.clear(); BASEMEM.clear(); rtMem.clear(); ENG.clear(); ENGDAYS.clear(); ZSET.clear();
  /* v513 (Chris, 27.12 23 h 25) : mémoire cache vidée entièrement après
     3 secondes, index temps réel compris — remplace la garde v497 dans
     l'intervalle Sources. Conséquence assumée : rouvrir un parcours après
     la libération relit le flux temps réel (appel Worker) et redécompresse
     le moteur depuis le cache téléphone compressé (0 appel R2 si frais). */
  mem.rt.clear(); mem.infos.clear(); mem.cfg = null; mem.cfgAt = 0; pfLogged.clear();
} catch {} }
export async function warmLight(env, lat, lon, pts) { // préchargement à l'ouverture : uniquement le moteur des parcours des dalles
  const P = Array.isArray(pts) ? pts.filter(p => p && isFinite(p.lat) && isFinite(p.lon)) : [];
  if (!P.length) return; // aucune dalle : aucun moteur, aucun temps réel téléchargés
  const L = await engineLoad(env, Date.now(), P); // la source la plus locale couvrant les dalles
}
// Moteur rapide : retélécharge l'horaire du jour de chaque source (après « Vider le cache »)
// Fichier du moteur utilisé aujourd'hui par chaque source (affiché dans Paramètres)
export async function engineInfo(env) {
  const I = await infos(env), now = Date.now();
  const CH = new Set(oneFeedPerDay(I.filter((x) => x.rt && x.rt[localYmd(x.tz, now)]), (x) => localYmd(x.tz, now)).map((x) => x.id)); // horaire retenu aujourd'hui (un par pays)
  return I.filter((x) => x.rt).map((x) => ({ chosen: CH.has(x.id), base: x.rtBase || null, packs: x.rtPacks || null, rtAll: x.rtPacks ? x.rt : null, ...(((x) => { const y = localYmd(x.tz, now), v = x.rt[y];
    const fut = {}; for (const [d, w] of Object.entries(x.rt)) if (+d > y) for (const hh of (typeof w === 'string' ? [w] : Object.values(w || {}))) if (!(hh in fut) || +d < fut[hh]) fut[hh] = +d; // fichiers des prochains jours : n° → 1er jour
    if (!v) return { id: x.id, name: x.name, y, h: null, fut };
    const zw = ZSET.get(x.id), zk = typeof v === 'object' ? Object.keys(v).filter((z) => !zw || zw.has(z)) : null, h = typeof v === 'object' ? (zk.length ? v[zk[0]] : Object.values(v)[0]) : v;
    const days = Object.keys(x.rt).filter((k) => JSON.stringify(x.rt[k]) === JSON.stringify(v)).map(Number).sort(); return { id: x.id, name: x.name, y, h, fut, key: `idx/${x.id}/o/${h}.json`, d0: days[0], d1: days[days.length - 1], built: x.built, zones: zk ? zk.length : 0, zonesAll: zk ? Object.keys(v).length : 0 }; })(x)) }));
}
export async function warmEngine(env, reset, lat, lon, pts) { // après « Vider » : uniquement le moteur des parcours des dalles
  if (reset) { rtMem.clear(); mem.infos.clear(); ENG.clear(); ENGDAYS.clear(); PACKMEM.clear(); BASEMEM.clear(); XMEM.clear(); }
  const P = Array.isArray(pts) ? pts.filter(p => p && isFinite(p.lat) && isFinite(p.lon)) : [];
  if (!P.length) return;
  await engineLoad(env, Date.now(), P); // rien d'autre : pas de téléchargement global
}
export async function warm(env) { /* aucun temps réel en arrière-plan : uniquement à l'ouverture d'un parcours */ }
export async function handleApi(env, path, q) {
  const ep = path.replace(/^\/api\/v\d+\//, '');
  switch (ep) {
    case 'plan': return plan(env, q);
    case 'stoptimes': return stoptimes(env, q);
    case 'trip': return tripEp(env, q);
    case 'legshape': return legShapeEp(env, q);
    case 'map/stops': return mapStops(env, q);
    case 'map/trips': return mapTrips(env, q);
    case 'geocode': return q.get('place') ? reverse(env, q) : json([]);
    case 'reverse-geocode': return reverse(env, q);
    default: return json({ error: 'inconnu' }, 404);
  }
}
