// Tracés des lignes qui suivent la route (bus) ou les voies (trains, trams) quand le GTFS n'a pas de shapes.txt.
// Serveurs OSRM locaux dans GitHub Actions, construits à partir d'OpenStreetMap (© contributeurs OpenStreetMap, ODbL).
import { spawn, execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { createReadStream } from 'node:fs';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { GEOFABRIK, download } from './geo.mjs';
import { existsSync, mkdirSync } from 'node:fs';

const up = new Map(); let nextPort = 5100;
// Points d'arrêt OpenStreetMap posés sur la chaussée / la voie (public_transport=stop_position, railway=stop|halt|tram_stop)
const normN = (x) => String(x || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/^[^,]*,\s*/, '').replace(/[^a-z0-9]+/g, ' ').trim();
async function osmStops(cc, pbf) {
  const g = `/tmp/osmstops-${cc}.osm.pbf`, out = `/tmp/osmstops-${cc}.geojsonseq`, ex = promisify(execFile);
  await ex('osmium', ['tags-filter', pbf, 'n/public_transport=stop_position', 'n/railway=stop,halt,tram_stop', '-o', g, '--overwrite'], { maxBuffer: 1 << 26 });
  await ex('osmium', ['export', g, '-f', 'geojsonseq', '-o', out, '--overwrite', '-x', 'print_record_separator=false'], { maxBuffer: 1 << 26 });
  const grid = new Map(); let n = 0;
  for await (const line of createInterface({ input: createReadStream(out) })) {
    let f; try { f = JSON.parse(line); } catch { continue; } const c = f.geometry?.coordinates, t = f.properties || {}; if (!c || f.geometry.type !== 'Point') continue;
    const rail = t.railway === 'stop' || t.railway === 'halt' || t.railway === 'tram_stop' || t.train === 'yes' || t.tram === 'yes' || t.light_rail === 'yes' || t.subway === 'yes';
    const bus = t.bus === 'yes' || t.trolleybus === 'yes' || (!rail && t.public_transport === 'stop_position');
    const p = { c, n: normN(t.name), R: rail, C: bus }, key = Math.floor(c[0] * 500) + '_' + Math.floor(c[1] * 500);
    if (!grid.has(key)) grid.set(key, []); grid.get(key).push(p); n++;
  }
  console.log(`${cc} : ${n} points d'arrêt OpenStreetMap`);
  // arrêt de l'horaire → point d'arrêt OSM le plus proche du même type (nom identique favorisé), à moins de 150 m
  return (k, q, name) => { const nm = normN(name), gx = Math.floor(q[0] * 500), gy = Math.floor(q[1] * 500); let best = null, bd = Infinity;
    for (let dx = -1; dx <= 1; dx++) for (let dy = -1; dy <= 1; dy++) for (const p of grid.get((gx + dx) + '_' + (gy + dy)) || []) { if (!p[k]) continue;
      let d = hav(q, p.c); if (d > 150) continue; if (nm && p.n && (p.n === nm || p.n.includes(nm) || nm.includes(p.n))) d *= 0.3; if (d < bd) { bd = d; best = p.c; } }
    return best; };
}
export function routerFor(cc, pbf) {
  if (up.has(cc)) return up.get(cc);
  const p = (async () => {
    if (!GEOFABRIK[cc]) return null;
    const pc = nextPort++, pr = nextPort++, pf = nextPort++, D = `/tmp/osrm-${cc}`;
    // carte OpenStreetMap : celle déjà téléchargée pour les adresses, sinon téléchargement en 8 connexions
    if (!(pbf && existsSync(pbf)) && !existsSync(`${D}/map.osm.pbf`)) { mkdirSync(D, { recursive: true });
      try { await download(`https://download.geofabrik.de/europe/${GEOFABRIK[cc]}-latest.osm.pbf`, `${D}/map.osm.pbf`); } catch (e) { console.error('téléchargement OSRM : ' + e.message); } }
    const ok = await new Promise((res) => {
      const ch = spawn('bash', [fileURLToPath(new URL('./osrm.sh', import.meta.url)), cc, GEOFABRIK[cc], String(pc), String(pr), pbf || '', String(pf)], { stdio: 'inherit' });
      ch.on('exit', (c) => res(c === 0)); ch.on('error', () => res(false));
    });
    if (!ok) { console.error(`OSRM ${cc} : préparation impossible, tracés en ligne droite`); return null; }
    return { car: `http://127.0.0.1:${pc}`, rail: `http://127.0.0.1:${pr}`, free: `http://127.0.0.1:${pf}` };
  })();
  up.set(cc, p); return p;
}
// Parcours avec étapes : un tracé par tronçon (entre deux étapes), demi-tour interdit aux étapes
export async function routeLegs(base, pts) {
  const url = `${base}/route/v1/driving/${pts.map((p) => p[0].toFixed(6) + ',' + p[1].toFixed(6)).join(';')}?overview=false&steps=true&geometries=geojson&continue_straight=true`;
  const r = await fetch(url).catch(() => null); if (!r || !r.ok) return null;
  const j = await r.json().catch(() => null); if (!j || j.code !== 'Ok' || !j.routes?.[0]) return null;
  return j.routes[0].legs.map((L) => { const c = []; for (const st of L.steps || []) for (const q of st.geometry?.coordinates || []) { const l = c[c.length - 1]; if (!l || l[0] !== q[0] || l[1] !== q[1]) c.push(q); } return { coords: c, dist: L.distance }; });
}
// pts : [[lon, lat], ...] → { coords: [[lon, lat], ...], dist (m) } ou null
export async function routeLine(base, pts) {
  const url = `${base}/route/v1/driving/${pts.map((p) => p[0].toFixed(6) + ',' + p[1].toFixed(6)).join(';')}?overview=full&geometries=geojson&continue_straight=false`;
  const r = await fetch(url).catch(() => null); if (!r || !r.ok) return null;
  const j = await r.json().catch(() => null); if (!j || j.code !== 'Ok' || !j.routes?.[0]) return null;
  return { coords: j.routes[0].geometry.coordinates, dist: j.routes[0].distance };
}

// Clé d'un tronçon (identique dans l'app, api.js) : type + coordonnées des deux arrêts à 5 décimales
export const segKey = (kind, a, b) => kind + a[0].toFixed(5) + ',' + a[1].toFixed(5) + ';' + b[0].toFixed(5) + ',' + b[1].toFixed(5);
export const fnv = (s) => { let h = 0x811c9dc5; for (let i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 0x01000193); } return h >>> 0; };
const isBus = (t) => t === 3 || t === 11 || (t >= 200 && t < 300) || (t >= 700 && t < 900);
const isRail = (t) => t === 0 || t === 1 || t === 2 || t === 5 || t === 7 || t === 12 || (t >= 100 && t < 200) || (t >= 400 && t < 500) || (t >= 900 && t < 1000) || t === 1400;
export const kindOf = (t) => (isBus(t) ? 'C' : isRail(t) ? 'R' : null); // v2 (majuscules) : tracé complet posé sur la route, arrêts compris
function enc5(coords, a0) { let out = '', pl = Math.round(a0[1] * 1e5), pn = Math.round(a0[0] * 1e5); // relatif à l'arrêt de départ
  const e = (v) => { v = v < 0 ? ~(v << 1) : v << 1; let s = ''; while (v >= 0x20) { s += String.fromCharCode((0x20 | (v & 0x1f)) + 63); v >>= 5; } return s + String.fromCharCode(v + 63); };
  for (const [lo, la] of coords) { const a = Math.round(la * 1e5), b = Math.round(lo * 1e5); out += e(a - pl) + e(b - pn); pl = a; pn = b; } return out; }
function simplify(p, tol) { if (p.length < 3) return p; const keep = new Uint8Array(p.length); keep[0] = keep[p.length - 1] = 1; const st = [[0, p.length - 1]];
  while (st.length) { const [a, b] = st.pop(); let md = 0, mi = -1; const [ax, ay] = p[a], [bx, by] = p[b], dx = bx - ax, dy = by - ay, L = dx * dx + dy * dy;
    for (let i = a + 1; i < b; i++) { const [x, y] = p[i]; let t = L ? ((x - ax) * dx + (y - ay) * dy) / L : 0; t = t < 0 ? 0 : t > 1 ? 1 : t; const ex = ax + t * dx - x, ey = ay + t * dy - y, d = ex * ex + ey * ey; if (d > md) { md = d; mi = i; } }
    if (mi > 0 && md > tol * tol) { keep[mi] = 1; st.push([a, mi], [mi, b]); } }
  return p.filter((_, i) => keep[i]); }
const hav = (a, b) => { const r = Math.PI / 180, x = (b[0] - a[0]) * r * Math.cos(((a[1] + b[1]) / 2) * r), y = (b[1] - a[1]) * r; return Math.sqrt(x * x + y * y) * 6371e3; };

// Tracés de toutes les sources GTFS installées du pays → geo/<CC>/sh/<xx>.json (256 paquets, compartiment public)
export async function buildShapes(B, feeds, cc, prog = () => {}, pbf) {
  const segs = new Map(), pats = new Map(); // clé → [kind, a, b] ; suites d'arrêts (parcours) → [kind, points]
  for (const f of feeds) {
    const mo = await B.get(`idx/${f.id}/meta.json`); if (!mo) continue;
    const meta = await mo.json(), hb = meta.h?.b || {};
    const names = Object.keys(hb); let n = 0, ni = 0;
    // paquets de courses lus en parallèle (32 à la fois) au lieu d'un par un
    await Promise.all(Array.from({ length: 32 }, async () => { while (ni < names.length) { const name = names[ni++];
      const o = await B.get(`idx/${f.id}/o/${hb[name]}.json`).catch(() => null); if (!o) continue;
      const pk = await o.json();
      for (const t of pk.t) {
        const k = kindOf((pk.r[t[1]] || [])[2]); if (!k) continue;
        // toutes les courses (bus et trains) sont tracées : les tracés des sources relient souvent les arrêts en ligne droite
        const st = t[4], ss = st.map((x) => pk.s[x[0]]).filter(Boolean), pp = ss.map((A) => [A[3], A[2]]), nn = ss.map((A) => A[1]);
        if (pp.length > 1) { const pkey = k + pp.map((q) => q[0].toFixed(5) + ',' + q[1].toFixed(5)).join(';'); if (!pats.has(pkey)) pats.set(pkey, [k, pp, nn]); }
        for (let j = 0; j + 1 < st.length; j++) { const A = pk.s[st[j][0]], Z = pk.s[st[j + 1][0]]; if (!A || !Z) continue;
          const a = [A[3], A[2]], b = [Z[3], Z[2]], key = segKey(k, a, b); if (!segs.has(key)) segs.set(key, [k, a, b, A[1], Z[1]]); } }
      if (++n % 50 === 0) prog(5 + (n / names.length) * 20, `tracés : lecture des courses ${f.name || f.id} (${n}/${names.length})`); } }));
  }
  if (!segs.size) throw new Error(feeds.length ? 'aucune course lue : attends la fin de l’indexation de l’horaire puis relance « Mettre à jour »' : 'aucun horaire GTFS installé pour ce pays');
  prog(25, `tracés : préparation des cartes routières et ferroviaires`);
  const srv = await routerFor(cc, pbf); if (!srv) throw new Error('OSRM indisponible');
  // arrêts OpenStreetMap à la place des arrêts de l'horaire pour calculer les tracés
  let OSM = () => null;
  try { OSM = await osmStops(cc, existsSync(`/tmp/osrm-${cc}/map.osm.pbf`) ? `/tmp/osrm-${cc}/map.osm.pbf` : pbf); } catch (e) { console.error(`${cc} : points d'arrêt OpenStreetMap illisibles : ${e.message}`); }
  const osmCache = new Map(), O = (k, q, name) => { const ck = k + q[0].toFixed(5) + q[1].toFixed(5) + name; if (!osmCache.has(ck)) osmCache.set(ck, OSM(k, q, name)); return osmCache.get(ck) || q; };
  { let hit = 0, tot = 0; for (const [, [k, a, b, na, nb]] of segs) { tot += 2; if (OSM(k, a, na)) hit++; if (OSM(k, b, nb)) hit++; }
    console.log(`${cc} : arrêts remplacés par le point OpenStreetMap : ${hit}/${tot}`); }
  // test : Genève → Lausanne sur les voies (diagnostic dans le journal)
  { const t = await fetch(`${srv.rail}/route/v1/driving/6.1424,46.2104;6.6291,46.5167?overview=false`).then((r) => r.text()).catch((e) => 'erreur ' + e.message);
    console.log(`${cc} : test rail Genève → Lausanne : ${String(t).slice(0, 300)}`); }
  // 1) Parcours entiers (tous les arrêts d'une course comme étapes, sans demi-tour aux arrêts) : chaque tronçon suit la route
  //    dans le bon sens, sans boucle autour d'un giratoire ni aller-retour. Un tronçon partagé garde le tracé du 1er parcours (ordre fixe).
  const packs = Array.from({ length: 256 }, () => ({})), best = new Map(), plist = [...pats.entries()].sort((x, y) => (x[0] < y[0] ? -1 : 1));
  let i = 0, done = 0, ok = 0, lastP = 0;
  const keep = (pi, k, a, b, coords, dist) => { if (!coords || coords.length < 2 || !(dist < hav(a, b) * 2.5 + 800)) return;
    const key = segKey(k, a, b), cur = best.get(key); if (!cur || pi < cur[0]) best.set(key, [pi, a, coords]); };
  const work = async () => { while (i < plist.length) { const pi = i++, [, [k, pts, nms]] = plist[pi]; const opts = pts.map((q, j) => O(k, q, nms[j]));
    for (let s0 = 0; s0 < pts.length - 1; s0 += 79) { const part = pts.slice(s0, s0 + 80);
      const legs = await routeLegs(k === 'C' ? srv.car : srv.rail, opts.slice(s0, s0 + 80)).catch(() => null);
      if (legs) legs.forEach((L, j) => keep(pi, k, part[j], part[j + 1], L.coords, L.dist)); }
    if (++done - lastP >= 1000) { lastP = done; prog(30 + (done / plist.length) * 45, `tracés : ${done.toLocaleString('fr-CH')}/${plist.length.toLocaleString('fr-CH')} parcours`); } } };
  await Promise.all(Array.from({ length: 48 }, work));
  // 2) Tronçons restés sans tracé (parcours refusé par OSRM) : un par un
  const rest = [...segs.entries()].filter(([key]) => !best.has(key)); i = 0;
  const work2 = async () => { while (i < rest.length) { const [, [k, a, b, na, nb]] = rest[i++];
    const r = await routeLine(k === 'C' ? srv.car : srv.rail, [O(k, a, na), O(k, b, nb)]).catch(() => null); if (r) keep(1e9, k, a, b, r.coords, r.dist); } };
  await Promise.all(Array.from({ length: 48 }, work2));
  // 3) Tronçons de bus trop longs (arrêt accroché à une petite rue voisine → détour) : on essaie les 3 routes les plus proches
  //    de chaque arrêt et on garde le chemin le plus court
  { const plen = (c) => { let L = 0; for (let j = 1; j < c.length; j++) L += hav(c[j - 1], c[j]); return L; };
    const near = async (p) => { const r = await fetch(`${srv.car}/nearest/v1/driving/${p[0].toFixed(6)},${p[1].toFixed(6)}?number=3`).then((x) => x.json()).catch(() => null);
      return (r?.waypoints || []).filter((w) => w.distance < 50).map((w) => w.location); };
    // tous les tronçons de bus qui ne vont pas à peu près tout droit (plus de 5 % + 15 m au-delà de la distance directe)
    const bad = [...best.entries()].filter(([key, [, a, coords]]) => key[0] === 'C' && segs.get(key) && plen(coords) > hav(a, segs.get(key)[2]) * 1.05 + 15);
    let fixed = 0; i = 0;
    const work3 = async () => { while (i < bad.length) { const [key, v] = bad[i++], [, a, b, na, nb] = segs.get(key), oa = O('C', a, na), ob = O('C', b, nb);
      const A = [oa, ...(await near(oa))], Bq = [ob, ...(await near(ob))]; let bestC = v[2], bestL = plen(v[2]);
      for (const p of A) for (const q of Bq) { const r = await routeLine(srv.car, [p, q]).catch(() => null); if (r && r.coords.length > 1 && r.dist < bestL - 10) { bestL = r.dist; bestC = r.coords; } }
      // détour causé par un sens unique ou une interdiction de tourner (souvent levés pour les bus sans que ce soit indiqué) : chemin libre gardé s'il est nettement plus court
      if (srv.free) { const f = await routeLine(srv.free, [oa, ob]).catch(() => null); if (f && f.coords.length > 1 && f.dist < bestL * 0.8 - 30) { bestL = f.dist; bestC = f.coords; } }
      if (bestC !== v[2]) { best.set(key, [v[0], a, bestC]); fixed++; } } };
    await Promise.all(Array.from({ length: 48 }, work3));
    console.log(`${cc} : ${fixed}/${bad.length} tronçons de bus raccourcis (arrêt accroché à la mauvaise rue)`); }
  for (const [key, [, a, coords]] of best) { const h = fnv(key); packs[h & 255][h.toString(36)] = enc5(simplify(coords, 0.00001), a); ok++; } // ≈ 1 m : courbes des voies et giratoires fidèles
  const list = [...segs.keys()];
  let bytes = 0;
  const { gzipSync } = await import('node:zlib'), { createHash } = await import('node:crypto');
  // incrémental : un paquet n'est renvoyé que si son contenu a changé (empreintes dans sh/manifest.json)
  const mo = await B.get(`geo/${cc}/sh/manifest.json`).catch(() => null); let old = {};
  if (mo) { try { old = JSON.parse(await mo.text()); } catch {} }
  const man = {}; let written = 0;
  for (let x = 0; x < 256; x++) { const name = x.toString(16).padStart(2, '0'), json = JSON.stringify(Object.fromEntries(Object.entries(packs[x]).sort((p, q) => (p[0] < q[0] ? -1 : 1)))); // ordre fixe : même contenu → même empreinte
    const h = createHash('sha1').update(json).digest('hex').slice(0, 12), o = String(old[name] || '').split(':');
    if (o[0] === h && +o[1]) { man[name] = old[name]; bytes += +o[1]; continue; }
    const body = gzipSync(json, { level: 9 }); bytes += body.length; written++; man[name] = h + ':' + body.length; // compressé (gzip, décompressé par le navigateur)
    await B.put(`geo/${cc}/sh/${name}.json`, body, { httpMetadata: { contentType: 'application/json', contentEncoding: 'gzip', cacheControl: 'public, max-age=86400' } }); }
  await B.put(`geo/${cc}/sh/manifest.json`, JSON.stringify(man), { httpMetadata: { contentType: 'application/json', cacheControl: 'no-cache' } });
  console.log(`${cc} : ${written}/256 paquets de tracés écrits (les autres n'ont pas changé)`);
  console.log(`${cc} : ${ok}/${list.length} tronçons tracés (OSRM)`);
  { const n = { C: [0, 0], R: [0, 0] }; for (const [key, [k]] of segs) { n[k][1]++; if (best.has(key)) n[k][0]++; }
    console.log(`${cc} : bus ${n.C[0]}/${n.C[1]}, trains ${n.R[0]}/${n.R[1]} tronçons tracés`); }
  return { segs: ok, bytes };
}
