// API compatible avec le sous-ensemble de MOTIS utilisé par BusDirect,
// calculée uniquement à partir des GTFS / GTFS-RT stockés sur Cloudflare.
import { tileKey, BUCKET_SIZE } from './gtfs.js';
import { decodeTripUpdates } from './rt.js';
import { withAuth } from './auth.js';

const mem = { metas: new Map(), tiles: new Map(), buckets: new Map(), rt: new Map() };
const lru = (m, k, v, max) => { m.set(k, v); if (m.size > max) m.delete(m.keys().next().value); return v; };

// ---------- Fuseaux horaires et calendriers ----------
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
function active(M, svc, ymd) {
  const x = M.cdS[svc];
  if (x) { if (x[1].has(ymd)) return false; if (x[0].has(ymd)) return true; }
  const c = M.cal[svc]; if (!c || ymd < c[1] || ymd > c[2]) return false;
  const [y, m, d] = ymdParts(ymd);
  return !!(c[0] & (1 << ((new Date(Date.UTC(y, m - 1, d)).getUTCDay() + 6) % 7)));
}

// ---------- Chargement des index ----------
async function staticFeeds(env) { return JSON.parse((await env.CFG.get('feeds')) || '[]').filter((f) => f.kind === 'static'); }
async function meta(env, id) {
  const c = mem.metas.get(id);
  if (c && Date.now() - c.at < 300e3) return c.M;
  const o = await env.BUCKET.get(`idx/${id}/meta.json`); if (!o) return null;
  const M = await o.json();
  M.id = id; M.sMap = {}; M.stops.forEach((s, i) => (M.sMap[s[0]] = i));
  M.cdS = {}; for (const [k, v] of Object.entries(M.cd)) M.cdS[k] = [new Set(v[0]), new Set(v[1])];
  M.tileSet = new Set(M.tiles);
  M.byTile = {}; M.grid ||= 20; M.stops.forEach((s, i) => (M.byTile[tileKey(s[2], s[3], M.grid)] ||= []).push(i));
  mem.metas.set(id, { at: Date.now(), M });
  return M;
}
async function allMetas(env) { return (await Promise.all((await staticFeeds(env)).map((f) => meta(env, f.id)))).filter(Boolean); }
async function tile(env, M, k) {
  if (!M.tileSet.has(k)) return {};
  const key = M.id + M.v + k; if (mem.tiles.has(key)) return mem.tiles.get(key);
  const o = await env.BUCKET.get(`idx/${M.id}/${M.v}/t/${k}.json`);
  return lru(mem.tiles, key, o ? await o.json() : {}, 60);
}
async function trip(env, M, ti) {
  const b = Math.floor(ti / BUCKET_SIZE), key = M.id + M.v + b;
  let arr = mem.buckets.get(key);
  if (!arr) { const o = await env.BUCKET.get(`idx/${M.id}/${M.v}/b/${b}.json`); arr = lru(mem.buckets, key, o ? await o.json() : [], 12); }
  return arr[ti - b * BUCKET_SIZE];
}

// ---------- Temps réel ----------
// Temps réel du même pays que la course (au plus 6 flux, limites de Cloudflare)
async function realtime(env, cc) {
  const c = mem.rt.get(cc || '');
  if (c && Date.now() - c.at < 20e3) return c.data;
  const feeds = JSON.parse((await env.CFG.get('feeds')) || '[]').filter((f) => f.kind === 'rt' && (!cc || !f.country || f.country === cc) && !/gtfs-sa|alert/i.test(f.url)).slice(0, 6);
  const all = {};
  await Promise.all(feeds.map(async (f) => {
    try {
      const [u, h] = withAuth(f);
      const r = await fetch(u, { headers: h, cf: { cacheTtl: 20, cacheEverything: true } });
      if (r.ok) Object.assign(all, decodeTripUpdates(new Uint8Array(await r.arrayBuffer())));
    } catch {}
  }));
  mem.rt.set(cc || '', { at: Date.now(), data: all });
  return all;
}
// Heures réelles (ms) pour chaque arrêt d'une course
function applyRt(u, st, base, M) {
  const out = st.map((s) => ({ a: base + s[1] * 1000, d: base + s[2] * 1000, cancelled: false }));
  if (!u) return { stops: out, rt: false };
  if (u.cancelled) { out.forEach((x) => (x.cancelled = true)); return { stops: out, rt: true }; }
  let delay = u.delay != null ? u.delay * 1000 : null;
  const ev = (e, sched) => (e ? (e.time ? e.time * 1000 - sched : e.delay != null ? e.delay * 1000 : null) : null);
  st.forEach((s, i) => {
    const raw = M.stops[s[0]][0];
    const x = u.stu.find((z) => z.seq === s[3]) || u.stu.find((z) => z.seq == null && z.stopId === raw);
    if (x) {
      if (x.rel === 1) out[i].cancelled = true;
      const da = ev(x.arr, out[i].a), dd = ev(x.dep, out[i].d);
      if (da != null || dd != null) delay = dd ?? da;
      out[i].a += da ?? delay ?? 0; out[i].d += dd ?? da ?? delay ?? 0;
    } else if (delay != null) { out[i].a += delay; out[i].d += delay; }
  });
  return { stops: out, rt: true };
}

// ---------- Construction des objets MOTIS ----------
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
const sid = (M, i) => M.id + '|' + M.stops[i][0];
function place(M, i, x, sched) {
  const s = M.stops[i];
  return { name: s[1], stopId: sid(M, i), lat: s[2], lon: s[3], track: s[4] || undefined, scheduledTrack: s[4] || undefined,
    arrival: iso(x.a), departure: iso(x.d), scheduledArrival: iso(sched.a), scheduledDeparture: iso(sched.d), cancelled: x.cancelled || undefined };
}
function encPoly(coords, prec = 6) {
  const f = 10 ** prec; let out = '', pl = 0, pn = 0;
  const enc = (v) => { v = v < 0 ? ~(v << 1) : v << 1; let s = ''; while (v >= 0x20) { s += String.fromCharCode((0x20 | (v & 0x1f)) + 63); v >>= 5; } return s + String.fromCharCode(v + 63); };
  for (const [lon, lat] of coords) { const a = Math.round(lat * f), b = Math.round(lon * f); out += enc(a - pl) + enc(b - pn); pl = a; pn = b; }
  return out;
}
async function transitLeg(env, M, ti, ymd, i0, i1) {
  const t = await trip(env, M, ti); const st = t[4], base = dayBase(M.tz, ymd);
  const rt = await realtime(env, M.country), live = applyRt(rt[t[0]], st, base, M);
  const sched = st.map((s) => ({ a: base + s[1] * 1000, d: base + s[2] * 1000 }));
  const r = M.routes[t[1]], L = live.stops;
  const from = place(M, st[i0][0], L[i0], sched[i0]), to = place(M, st[i1][0], L[i1], sched[i1]);
  return {
    mode: modeOf(r[2]), from, to,
    startTime: iso(L[i0].d), endTime: iso(L[i1].a), scheduledStartTime: iso(sched[i0].d), scheduledEndTime: iso(sched[i1].a),
    duration: Math.round((L[i1].a - L[i0].d) / 1000), realTime: live.rt,
    routeShortName: r[0] || r[1], displayName: r[0] || r[1], routeColor: r[3] || undefined, routeTextColor: r[4] || undefined,
    agencyName: M.agencies[r[5]] || Object.values(M.agencies)[0] || '', headsign: M.heads[t[3]] || M.stops[st[st.length - 1][0]][1],
    tripId: `${M.id}|${ti}|${ymd}`, routeId: M.routeIds[t[1]],
    intermediateStops: st.slice(i0 + 1, i1).map((s, k) => place(M, s[0], L[i0 + 1 + k], sched[i0 + 1 + k])),
    legGeometry: { points: encPoly(st.slice(i0, i1 + 1).map((s) => [M.stops[s[0]][3], M.stops[s[0]][2]])), precision: 6 },
    source: M.attribution || M.name,
  };
}

// ---------- Géométrie ----------
const km = (a, b) => { const R = 6371, dLa = ((b.lat - a.lat) * Math.PI) / 180, dLo = ((b.lon - a.lon) * Math.PI) / 180;
  const h = Math.sin(dLa / 2) ** 2 + Math.cos((a.lat * Math.PI) / 180) * Math.cos((b.lat * Math.PI) / 180) * Math.sin(dLo / 2) ** 2; return 2 * R * Math.asin(Math.sqrt(h)); };
const WALK = 1.2; // m/s, avec détour
const walkSec = (m) => Math.round((m * 1.3) / WALK);
function walkLeg(a, b, t0) {
  const m = km(a, b) * 1000, d = walkSec(m);
  return { mode: 'WALK', from: { name: a.name || 'START', lat: a.lat, lon: a.lon, stopId: a.stopId }, to: { name: b.name || 'END', lat: b.lat, lon: b.lon, stopId: b.stopId },
    startTime: iso(t0), endTime: iso(t0 + d * 1000), duration: d, distance: Math.round(m * 1.3),
    legGeometry: { points: encPoly([[a.lon, a.lat], [b.lon, b.lat]]), precision: 6 } };
}
async function nearStops(env, p, radiusM, max = 20) {
  const out = [];
  for (const M of await allMetas(env)) M.stops.forEach((s, i) => { const d = km(p, { lat: s[2], lon: s[3] }) * 1000; if (d <= radiusM) out.push({ M, i, d }); });
  return out.sort((a, b) => a.d - b.d).slice(0, max);
}
async function parsePlace(env, s) {
  const m = /^(-?\d+(?:\.\d+)?),\s*(-?\d+(?:\.\d+)?)/.exec(s || '');
  if (m) return { lat: +m[1], lon: +m[2] };
  const k = s.indexOf('|'); if (k < 0) return null;
  const M = await meta(env, s.slice(0, k)); if (!M) return null;
  const i = M.sMap[s.slice(k + 1)]; if (i == null) return null;
  const st = M.stops[i];
  return { lat: st[2], lon: st[3], name: st[1], stopId: s, M, i };
}

// Arrêts à moins de 200 m, dans tous les fichiers GTFS (quais d'une gare, arrêts voisins d'un autre réseau)
const nbCache = new Map();
async function neighbors(env, M, i) {
  const ck = M.id + M.v + '|' + i;
  if (nbCache.has(ck)) return nbCache.get(ck);
  const s = M.stops[i], p = { lat: s[2], lon: s[3] }, out = [];
  for (const N of await allMetas(env))
    for (const j of N.byTile[tileKey(s[2], s[3], N.grid)] || []) {
      const d = km(p, { lat: N.stops[j][2], lon: N.stops[j][3] }) * 1000;
      if (d <= 200) out.push({ N, j, d });
    }
  return lru(nbCache, ck, out, 5000);
}

// Départs depuis un arrêt entre t0 et t1
async function departures(env, M, i, t0, t1, withLast = false) {
  const s = M.stops[i], list = (await tile(env, M, tileKey(s[2], s[3], M.grid)))[i] || [], out = [];
  const y = localYmd(M.tz, t0);
  for (const ymd of [addDays(y, -1), y, addDays(y, 1)]) {
    const base = dayBase(M.tz, ymd);
    for (const e of list) { const ms = base + e[0] * 1000; if (ms >= t0 && ms <= t1 && (withLast || !e[6]) && active(M, M.svcs[e[3]], ymd)) out.push({ ms, e, ymd }); }
  }
  return out.sort((a, b) => a.ms - b.ms);
}

// ---------- Endpoints ----------
const json = (d, s = 200, h = {}) => new Response(JSON.stringify(d), { status: s, headers: { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', ...h } });

async function plan(env, q) {
  const from = await parsePlace(env, q.get('fromPlace')), to = await parsePlace(env, q.get('toPlace'));
  if (!from || !to) return json({ error: 'lieu inconnu' }, 400);
  const t0 = +new Date(q.get('pageCursor') || q.get('time') || Date.now());
  const n = Math.min(+q.get('numItineraries') || 6, 12), win = (+q.get('searchWindow') || 5400) * 1000;
  const preMax = +q.get('maxPreTransitTime') || 900, postMax = q.get('maxPostTransitTime') != null ? +q.get('maxPostTransitTime') : 900;
  const res = { from, to, itineraries: [], direct: [] };

  const directM = km(from, to) * 1000;
  if ((q.get('directModes') || 'WALK').includes('WALK') && walkSec(directM) <= (+q.get('maxDirectTime') || 3600)) {
    const w = walkLeg(from, to, t0);
    res.direct.push({ duration: w.duration, startTime: w.startTime, endTime: w.endTime, transfers: 0, legs: [w] });
  }
  if (q.get('transitModes') === '' || directM < 50) return json(res);

  // Arrêts de départ / d'arrivée possibles
  const radius = (p, maxS) => (p.M ? 250 : Math.min(1200, (maxS * WALK) / 1.3));
  const origins = (await nearStops(env, from, radius(from, preMax), 15));
  if (from.M && !origins.some((o) => o.M === from.M && o.i === from.i)) origins.unshift({ M: from.M, i: from.i, d: 0 });
  const dests = new Map();
  for (const d of await nearStops(env, to, postMax === 0 ? 30 : radius(to, postMax), 25)) dests.set(d.M.id + '|' + d.i, d);
  if (to.M) dests.set(to.M.id + '|' + to.i, { M: to.M, i: to.i, d: 0 });
  if (!origins.length || !dests.size) return json(res);

  // Trajets directs (sans correspondance)
  const cands = [];
  for (const o of origins) {
    const walk = o.d ? walkSec(o.d) * 1000 : 0;
    for (const dep of await departures(env, o.M, o.i, t0 + walk, t0 + walk + win)) cands.push({ o, dep, walk });
  }
  cands.sort((a, b) => a.dep.ms - b.dep.ms);
  const seen = new Set();
  for (const c of cands.slice(0, 250)) {
    if (res.itineraries.length >= n) break; // directs
    const { o, dep } = c, [, ti, pos] = dep.e, key = o.M.id + ti + dep.ymd;
    if (seen.has(key)) continue;
    const t = await trip(env, o.M, ti); if (!t) continue;
    let best = null;
    for (let p = pos + 1; p < t[4].length; p++) {
      const d = dests.get(o.M.id + '|' + t[4][p][0]);
      if (d) { const score = t[4][p][1] + walkSec(d.d); if (!best || score < best.score) best = { p, d, score }; }
    }
    if (!best) continue;
    seen.add(key);
    const leg = await transitLeg(env, o.M, ti, dep.ymd, pos, best.p);
    if (leg.from.cancelled) continue;
    const legs = [];
    if (o.d > 30) { const w = walkLeg(from, { ...leg.from }, +new Date(leg.startTime) - walkSec(o.d) * 1000); legs.push(w); }
    legs.push(leg);
    if (best.d.d > 30) legs.push(walkLeg({ ...leg.to }, to, +new Date(leg.endTime)));
    const st = legs[0].startTime, en = legs[legs.length - 1].endTime;
    res.itineraries.push({ duration: Math.round((new Date(en) - new Date(st)) / 1000), startTime: st, endTime: en, transfers: 0, legs });
  }
  // Trajets avec une correspondance
  if (q.get('maxTransfers') !== '0') {
    const MIN_TR = 120e3, MAX_WAIT = 45 * 60e3, horizon = t0 + win + 4 * 3600e3;
    // Courses qui desservent un arrêt d'arrivée : clé "flux|course|jour" -> position et marche finale
    const reach = new Map();
    for (const d of dests.values())
      for (const x of await departures(env, d.M, d.i, t0, horizon, true)) {
        const k = d.M.id + '|' + x.e[1] + '|' + x.ymd, cur = reach.get(k), sc = x.ms + walkSec(d.d) * 1000;
        if (!cur || sc < cur.sc) reach.set(k, { pos: x.e[2], d, sc });
      }
    const firsts = [], used = new Set();
    for (const c of cands) {
      const k = c.o.M.id + c.dep.e[1] + c.dep.ymd;
      if (used.has(k)) continue; used.add(k); firsts.push(c);
      if (firsts.length >= 60) break;
    }
    const found = [];
    for (const c of firsts) {
      const { o, dep } = c, M = o.M, [, ti, pos] = dep.e, t = await trip(env, M, ti); if (!t) continue;
      const rd = reach.get(M.id + '|' + ti + '|' + dep.ymd); if (rd && rd.pos > pos) continue; // déjà direct
      const base = dayBase(M.tz, dep.ymd);
      let best = null;
      for (let p = pos + 1; p < t[4].length; p++) {
        const arr = base + t[4][p][1] * 1000;
        if (best && arr >= best.sc) break;
        for (const nb of await neighbors(env, M, t[4][p][0])) {
          const ready = arr + Math.max(MIN_TR, walkSec(nb.d) * 1000);
          for (const x of await departures(env, nb.N, nb.j, ready, ready + MAX_WAIT)) {
            if (nb.N === M && x.e[1] === ti) continue;
            const r = reach.get(nb.N.id + '|' + x.e[1] + '|' + x.ymd);
            if (r && r.pos > x.e[2] && (!best || r.sc < best.sc)) best = { p, x, r, nb, sc: r.sc };
          }
        }
      }
      if (best) found.push({ c, best });
    }
    for (const { c, best } of found.sort((a, b) => a.best.sc - b.best.sc).slice(0, n)) {
      const { o, dep } = c, M = o.M, { x, r, p } = best;
      const l1 = await transitLeg(env, M, dep.e[1], dep.ymd, dep.e[2], p);
      const l2 = await transitLeg(env, best.nb.N, x.e[1], x.ymd, x.e[2], r.pos);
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
    // Retire les correspondances moins bonnes qu'un trajet direct
    const directs = res.itineraries.filter((i) => !i.transfers);
    res.itineraries = res.itineraries.filter((i) => !i.transfers || !directs.some((d) => d.startTime >= i.startTime && d.endTime <= i.endTime))
      .sort((a, b) => new Date(a.startTime) - new Date(b.startTime)).slice(0, n);
  }
  const last = res.itineraries.at(-1);
  if (last) res.nextPageCursor = iso(+new Date(last.legs.find((l) => l.mode !== 'WALK').scheduledStartTime) + 60e3);
  return json(res);
}

async function stoptimes(env, q) {
  const t0 = +new Date(q.get('time') || Date.now()), n = Math.min(+q.get('n') || 20, 100);
  let pts = [];
  if (q.get('stopId')) { const p = await parsePlace(env, q.get('stopId')); if (p?.M) pts = [{ M: p.M, i: p.i }]; }
  else if (q.get('center')) { const [la, lo] = q.get('center').split(',').map(Number); pts = await nearStops(env, { lat: la, lon: lo }, +q.get('radius') || 100, 10); }
  const all = [];
  for (const p of pts) for (const d of await departures(env, p.M, p.i, t0 - 120e3, t0 + 6 * 3600e3)) all.push({ ...d, M: p.M });
  all.sort((a, b) => a.ms - b.ms);
  const out = [];
  for (const d of all.slice(0, n)) {
    const [, ti, pos] = d.e, t = await trip(env, d.M, ti);
    const leg = await transitLeg(env, d.M, ti, d.ymd, pos, t[4].length - 1);
    out.push({ place: leg.from, mode: leg.mode, realTime: leg.realTime, headsign: leg.headsign, routeShortName: leg.routeShortName, displayName: leg.displayName,
      routeColor: leg.routeColor, routeTextColor: leg.routeTextColor, agencyName: leg.agencyName, tripId: leg.tripId, cancelled: !!leg.from.cancelled });
  }
  return json({ stopTimes: out });
}

async function tripEp(env, q) {
  const [id, ti, ymd] = String(q.get('tripId') || '').split('|');
  const M = await meta(env, id); if (!M || ti == null) return json({ error: 'course inconnue' }, 404);
  const t = await trip(env, M, +ti); if (!t) return json({ error: 'course inconnue' }, 404);
  const leg = await transitLeg(env, M, +ti, +ymd, 0, t[4].length - 1);
  return json({ duration: leg.duration, startTime: leg.startTime, endTime: leg.endTime, transfers: 0, legs: [leg] });
}

async function mapStops(env, q) {
  const [a, b] = [q.get('min'), q.get('max')].map((s) => String(s || '').split(',').map(Number));
  const la0 = Math.min(a[0], b[0]), la1 = Math.max(a[0], b[0]), lo0 = Math.min(a[1], b[1]), lo1 = Math.max(a[1], b[1]), out = [];
  for (const M of await allMetas(env)) M.stops.forEach((s, i) => {
    if (s[2] >= la0 && s[2] <= la1 && s[3] >= lo0 && s[3] <= lo1 && out.length < 800) out.push({ name: s[1], stopId: sid(M, i), lat: s[2], lon: s[3], track: s[4] || undefined });
  });
  return json(out);
}

const nrm = (s) => String(s).toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/[^a-z0-9]+/g, ' ').trim();
async function geocode(env, q) {
  const text = q.get('text'), placeQ = q.get('place');
  const near = placeQ ? { lat: +placeQ.split(',')[0], lon: +placeQ.split(',')[1] } : null;
  if (!text && near) return json((await nearStops(env, near, 2000, 10)).map(({ M, i }) => ({ type: 'STOP', id: sid(M, i), name: M.stops[i][1], lat: M.stops[i][2], lon: M.stops[i][3] })));
  const words = nrm(text).split(' ').filter(Boolean), seen = new Set(), stops = [];
  for (const M of await allMetas(env)) M.stops.forEach((s, i) => {
    const n = nrm(s[1]); if (!words.every((w) => n.includes(w))) return;
    const k = n + '|' + s[2].toFixed(2) + s[3].toFixed(2); if (seen.has(k)) return; seen.add(k); // un seul résultat par station (~1 km)
    const score = (n === words.join(' ') ? -1 : n.startsWith(words[0]) ? 0 : 1) + (near ? km(near, { lat: s[2], lon: s[3] }) / 50 : 0);
    stops.push({ type: 'STOP', id: sid(M, i), name: s[1], lat: s[2], lon: s[3], score, source: 'gtfs', areas: [{ name: M.name || '', default: true }] });
  });
  stops.sort((a, b) => a.score - b.score);
  let out = stops.slice(0, 15);
  if (q.get('type') !== 'STOP') {
    // Adresses et lieux : Nominatim (OpenStreetMap)
    try {
      const u = `https://nominatim.openstreetmap.org/search?format=jsonv2&limit=6&accept-language=${q.get('language') || 'fr'}&q=${encodeURIComponent(text)}` +
        (near ? `&viewbox=${near.lon - 0.5},${near.lat + 0.5},${near.lon + 0.5},${near.lat - 0.5}` : '');
      const r = await fetch(u, { headers: { 'User-Agent': 'BusDirect/1.0 (cloudflare worker)' }, cf: { cacheTtl: 86400, cacheEverything: true } });
      if (r.ok) out = out.concat((await r.json()).map((x) => ({ type: x.addresstype === 'road' || x.type === 'house' ? 'ADDRESS' : 'PLACE', id: 'osm:' + x.osm_id, name: x.name || x.display_name.split(',')[0], lat: +x.lat, lon: +x.lon, areas: [{ name: x.display_name.split(',').slice(1, 3).join(',').trim() }] })));
    } catch {}
  }
  return json(out);
}

export async function handleApi(env, path, q) {
  const ep = path.replace(/^\/api\/v\d+\//, '');
  switch (ep) {
    case 'plan': return plan(env, q);
    case 'stoptimes': return stoptimes(env, q);
    case 'trip': return tripEp(env, q);
    case 'map/stops': return mapStops(env, q);
    case 'map/trips': return json([]); // positions des véhicules : non disponibles sans moteur MOTIS
    case 'geocode': return geocode(env, q);
    case 'reverse-geocode': return geocode(env, new URLSearchParams({ place: q.get('place') || '' }));
    default: return json({ error: 'inconnu' }, 404);
  }
}
