// Tracés des lignes qui suivent la route (bus) ou les voies (trains, trams) quand le GTFS n'a pas de shapes.txt.
// Serveurs OSRM locaux dans GitHub Actions, construits à partir d'OpenStreetMap (© contributeurs OpenStreetMap, ODbL).
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { GEOFABRIK, download, pbfUrls } from './geo.mjs';
import { existsSync, mkdirSync } from 'node:fs';

const up = new Map(); let nextPort = 5100;
export function routerFor(cc, pbf) {
  if (up.has(cc)) return up.get(cc);
  const p = (async () => {
    if (!GEOFABRIK[cc]) return null;
    const pc = nextPort++, pr = nextPort++, pf = nextPort++, D = `/tmp/osrm-${cc}`;
    // carte OpenStreetMap : celle déjà téléchargée pour les adresses, sinon téléchargement en 8 connexions
    if (!(pbf && existsSync(pbf)) && !existsSync(`${D}/map.osm.pbf`)) { mkdirSync(D, { recursive: true });
      await download(pbfUrls(cc), `${D}/map.osm.pbf`); /* v483 : même repli miroir que geo */ } /* v429 : échec nommé, plus de préparation OSRM sur carte absente/tronquée */
    /* v450 : sortie gardée (dernières lignes) pour nommer la cause dans l'erreur visible,
       au lieu du générique « OSRM indisponible » de la capture Andorre du 24.12. */
    const run = await new Promise((res) => {
      const ch = spawn('bash', [fileURLToPath(new URL('./osrm.sh', import.meta.url)), cc, GEOFABRIK[cc], String(pc), String(pr), pbf || '', String(pf)], { stdio: ['ignore', 'pipe', 'pipe'] });
      let tail = ''; const keep = (d) => { process.stdout.write(d); tail = (tail + d).slice(-4000); };
      ch.stdout.on('data', keep); ch.stderr.on('data', keep);
      ch.on('exit', (c) => res({ c, tail })); ch.on('error', (e) => res({ c: -1, tail: tail + e.message }));
    });
    if (run.c !== 0) { up.delete(cc); /* échec non gardé en cache : un nouvel appel retente */
      /* v515 : la vraie cause OSRM (bad_alloc, disque plein…) était filtrée,
         seul le générique « profil bus refusé » remontait dans Sources. */
      const lines = run.tail.split('\n').map((x) => x.trim()).filter(Boolean);
      const why = [...lines.filter((x) => /ERREUR|indisponible|arrêté|refusé/i.test(x)).slice(-1),
        ...lines.filter((x) => /bad_alloc|no space|killed|exception|error/i.test(x)).slice(-2)].join(' ; ').slice(0, 300);
      throw new Error(`OSRM indisponible pour ${cc} (profil bus, code ${run.c})${why ? ' : ' + why : ''}`); }
    /* v450 : rail/libre optionnels (petit pays sans voies ferrées) — marqueurs posés par osrm.sh */
    const rail = existsSync(`${D}/rail.unavailable`) ? null : `http://127.0.0.1:${pr}`;
    const free = existsSync(`${D}/free.unavailable`) ? null : `http://127.0.0.1:${pf}`;
    if (!rail) console.log(`${cc} : OSRM rail indisponible, tracés bus seuls (erreur si des tronçons ferroviaires existent)`);
    if (!free) console.log(`${cc} : OSRM libre indisponible, tracés bus sans repli libre`);
    return { car: `http://127.0.0.1:${pc}`, rail, free };
  })();
  up.set(cc, p); return p;
}
// Parcours avec étapes : un tracé par tronçon (entre deux étapes), demi-tour interdit aux étapes
/* v505 : géométries en polyline6 au lieu de GeoJSON — mêmes points (1e-6°, le
   stockage arrondit à 1e-5°), réponse OSRM et JSON.parse beaucoup plus légers
   sur des dizaines de milliers de parcours. */
export function decPoly6(str) { const out = []; let i = 0, la = 0, lo = 0;
  while (i < str.length) { for (const which of [0, 1]) { let x = 0, sh = 0, b;
      do { b = str.charCodeAt(i++) - 63; x |= (b & 31) << sh; sh += 5; } while (b >= 32);
      const d = (x & 1) ? ~(x >> 1) : (x >> 1); if (which === 0) la += d; else lo += d; }
    out.push([lo / 1e6, la / 1e6]); }
  return out; }
export async function routeLegs(base, pts) {
  const url = `${base}/route/v1/driving/${pts.map((p) => p[0].toFixed(6) + ',' + p[1].toFixed(6)).join(';')}?overview=false&steps=true&geometries=polyline6&continue_straight=true`;
  const r = await fetch(url, { signal: AbortSignal.timeout(15000) }).catch(() => null); /* v503 : 15 s max par morceau, découpé ensuite (queue 39'011/39'227 bloquée 5 min le 26.12) */ if (!r || !r.ok) return null;
  const j = await r.json().catch(() => null); if (!j || j.code !== 'Ok' || !j.routes?.[0]) return null;
  return j.routes[0].legs.map((L) => { const c = []; for (const st of L.steps || []) for (const q of decPoly6(st.geometry || '')) { const l = c[c.length - 1]; if (!l || l[0] !== q[0] || l[1] !== q[1]) c.push(q); } return { coords: c, dist: L.distance }; });
}
// pts : [[lon, lat], ...] → { coords: [[lon, lat], ...], dist (m) } ou null
export async function routeLine(base, pts) {
  const url = `${base}/route/v1/driving/${pts.map((p) => p[0].toFixed(6) + ',' + p[1].toFixed(6)).join(';')}?overview=full&geometries=polyline6&continue_straight=false`;
  const r = await fetch(url, { signal: AbortSignal.timeout(15000) }).catch(() => null); /* v503 */ if (!r || !r.ok) return null;
  const j = await r.json().catch(() => null); if (!j || j.code !== 'Ok' || !j.routes?.[0]) return null;
  return { coords: decPoly6(j.routes[0].geometry || ''), dist: j.routes[0].distance };
}

// Clé d'un tronçon (identique dans l'app, api.js) : type + coordonnées des deux arrêts à 5 décimales
export const segKey = (kind, a, b) => kind + a[0].toFixed(5) + ',' + a[1].toFixed(5) + ';' + b[0].toFixed(5) + ',' + b[1].toFixed(5);
export const fnv = (s) => { let h = 0x811c9dc5; for (let i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 0x01000193); } return h >>> 0; };
const isBus = (t) => t === 3 || t === 11 || (t >= 200 && t < 300) || (t >= 700 && t < 900);
const isRail = (t) => t === 0 || t === 1 || t === 2 || t === 5 || t === 6 || t === 7 || t === 12 || (t >= 100 && t < 200) || (t >= 400 && t < 500) || (t >= 900 && t < 1000) || (t >= 1300 && t < 1400) || t === 1400; /* v479 : téléphériques tracés comme les funiculaires */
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
// Parcours (suites d'arrêts) lus dans le fichier du moteur rapide (index allégé : plus de fichiers de courses)
const DIAG = [];
async function engineShapes(B, f, meta, segs, pats, prog) {
  const { gunzip, brotliDecompress } = await import('node:zlib'); const seen = new Set(); /* v384 : décompression asynchrone */
  const decA = (fn, u) => new Promise((res, rej) => fn(u, (e, b) => (e ? rej(e) : res(new Uint8Array(b)))));
  /* v498 : blocs BDB1 des morceaux moteur (voir gtfs.js packBlocks) */
  const decPart = async (enc, u) => { if (!(u.length > 4 && u[0] === 0x42 && u[1] === 0x44 && u[2] === 0x42 && u[3] === 0x31)) return decA(enc === 'gzip' ? gunzip : brotliDecompress, u);
    let q = 4; const get = () => { let x = 0, s = 0, b; do { b = u[q++]; x |= (b & 127) << s; s += 7; } while (b & 128); return x >>> 0; };
    const plainLen = get(), n = get(), lens = []; for (let i = 0; i < n; i++) lens.push(get());
    const out = new Uint8Array(plainLen); let o = 0;
    for (const l of lens) { const b = await decA(brotliDecompress, u.subarray(q, q + l)); q += l; out.set(b.subarray(0, plainLen - o), o); o += b.length; }
    if (o !== plainLen) throw new Error('blocs BDB1 : ' + o + '/' + plainLen); return out; };
  /* fichier unique (rtPacks) : base (arrêts, lignes) + courses communes + morceaux ; chaque morceau compressé seul */
  if (meta.rtPacks && Object.keys(meta.rtPacks).length) {
    for (const [HF, P] of Object.entries(meta.rtPacks)) {
      const o = await B.get(`idx/${f.id}/o/${HF}.json`).catch(() => null); if (!o) { DIAG.push(`${f.id}/${HF} : absent`); continue; }
      const all = new Uint8Array(await o.arrayBuffer()), part = async ([a, l]) => decPart(P.enc, all.subarray(a, a + l)); /* v498 */
      const base = JSON.parse(new TextDecoder().decode(await part(P.b))), S = base.s.la.map((la, i) => [la, base.s.lo[i]]);
      const blob = (u) => { let q = 0; const get = () => { let x = 0, s2 = 0, b; do { b = u[q++]; x |= (b & 127) << s2; s2 += 7; } while (b & 128); return x >>> 0; }, gz = () => { const x = get(); return (x >>> 1) ^ -(x & 1); };
        const ver = get(); if (ver !== 4 && ver !== 5) { DIAG.push(`${f.id}/${HF} : version moteur ${ver} non lue par les tracés`); return; } const nS = get(), R = get(), nTr = get(); get(); /* v429 : moteur format 5 (v376) — le lecteur n'acceptait que 4 et rendait 0 course en silence (capture 24.12 03 h 42, « aucune course lue », moteur geo écrasé à 3 Ko) */
        const nst = new Int32Array(R), ntr = new Int32Array(R); let nRS = 0, nTM = 0; for (let r = 0; r < R; r++) { nst[r] = get(); ntr[r] = get(); nRS += nst[r]; nTM += nst[r] * ntr[r] * 2; }
        const rStops = new Int32Array(nRS); { let pp = 0; for (let i = 0; i < nRS; i++) rStops[i] = pp += gz(); }
        for (let i = 0; i < nTr; i++) gz(); if (ver === 5) q += Math.ceil(nTr / 4); else for (let i = 0; i < nTr; i++) get(); /* v429 : format 5, décalage jour sur 2 bits/course */ for (let i = 0; i < nTM; i++) get(); let nTx = 0; for (let i = 0; i < nS; i++) nTx += get(); for (let i = 0; i < nTx; i++) { get(); get(); }
        const nd = get(); for (let k = 0; k < nd; k++) { get(); const c = get(); for (let i = 0; i < c; i++) get(); }
        const L = get(), X = JSON.parse(new TextDecoder().decode(u.subarray(q, q + L))), rc = X.t.r, rb = Buffer.from(rc.b, 'base64'), RC = rc.w === 2 ? new Uint16Array(rb.buffer, rb.byteOffset, rb.length >> 1) : new Uint32Array(rb.buffer, rb.byteOffset, rb.length >> 2);
        let off = 0, ft = 0;
        for (let r = 0; r < R; r++) { const k = kindOf((base.r[RC[ft]] || [])[2]); const st = rStops.subarray(off, off + nst[r]); off += nst[r]; ft += ntr[r]; if (!k) continue;
          const pp = [...st].map((g) => S[g]).filter((A) => A && (A[0] || A[1])).map((A) => [A[1], A[0]]); /* v429 : arrêts hors base (0,0) écartés */
          if (pp.length > 1) { const pkey = k + pp.map((q2) => q2[0].toFixed(5) + ',' + q2[1].toFixed(5)).join(';'); if (!pats.has(pkey)) pats.set(pkey, [k, pp]); }
          for (let j = 0; j + 1 < pp.length; j++) { const a = pp[j], b = pp[j + 1], key = segKey(k, a, b); if (!segs.has(key)) segs.set(key, [k, a, b]); } } };
      try { blob(await part(P.g)); const seenW = new Set(); for (const w of P.w) { const u = await part(w); const { createHash } = await import('node:crypto'); const wh = createHash('sha1').update(u).digest('hex'); if (seenW.has(wh)) continue; seenW.add(wh); /* v425 : semaines identiques (mêmes parcours) parsées une seule fois */ let q = 0; const get = () => { let x = 0, s2 = 0, b; do { b = u[q++]; x |= (b & 127) << s2; s2 += 7; } while (b & 128); return x >>> 0; };
          const nd = get(); for (let d = 0; d < nd; d++) { get(); const c = get(); for (let i = 0; i < c; i++) get(); } blob(u.subarray(q)); } }
      catch (e) { DIAG.push(`${f.id}/${HF} : ${e.message}`); }
      prog(20, `tracés : parcours lus dans le fichier unique ${f.name || f.id}`);
    }
    return;
  }
  for (const h of new Set(Object.values(meta.rt).flatMap((v) => (typeof v === 'string' ? [v] : Object.values(v || {}))))) { // un fichier par jour, ou un par région if (seen.has(h)) continue; seen.add(h);
    const o = await B.get(`idx/${f.id}/o/${h}.json`).catch((e) => (DIAG.push(`${f.id}/${h} : lecture ${e.message}`), null)); if (!o) { DIAG.push(`${f.id}/${h} : absent`); continue; }
    let u = new Uint8Array(await o.arrayBuffer()); if (u[0] === 0x1f && u[1] === 0x8b) u = await decA(gunzip, u); /* Brotli : déjà décompressé par r2.mjs */ // moteur en Brotli
    let q = 0; const get = () => { let x = 0, s = 0, b; do { b = u[q++]; x |= (b & 127) << s; s += 7; } while (b & 128); return x >>> 0; }, gz = () => { const x = get(); return (x >>> 1) ^ -(x & 1); };
    if (meta.rtv !== 2) { DIAG.push(`${f.id} : moteur rtv ${meta.rtv}`); return; }
    try {
    const ver = get(); if (ver !== 4 && ver !== 5) { /* v429 : format 5 accepté */ DIAG.push(`${f.id}/${h} : version ${ver} (octets ${[...u.slice(0, 4)].join(',')})`); continue; } const nS = get(), R = get(), nTr = get(), nT2 = get();
    const nst = new Int32Array(R), ntr = new Int32Array(R); let nRS = 0, nTM = 0; for (let r = 0; r < R; r++) { nst[r] = get(); ntr[r] = get(); nRS += nst[r]; nTM += nst[r] * ntr[r] * 2; }
    const rStops = new Int32Array(nRS); { let p = 0; for (let i = 0; i < nRS; i++) rStops[i] = p += gz(); }
    const firstTrip = new Int32Array(R); { let o2 = 0; for (let r = 0; r < R; r++) { firstTrip[r] = o2; o2 += ntr[r]; } }
    const tTi = new Int32Array(nTr); { let p = 0; for (let i = 0; i < nTr; i++) tTi[i] = p += gz(); }
    if (ver === 5) q += Math.ceil(nTr / 4); else for (let i = 0; i < nTr; i++) get(); /* v429 */ for (let i = 0; i < nTM; i++) get(); let nTx = 0; for (let i = 0; i < nS; i++) nTx += get(); for (let i = 0; i < nTx; i++) { get(); get(); } // moteur découpé : seulement les correspondances des arrêts de la région (pas nT2)
    const nd = get(); for (let k = 0; k < nd; k++) { get(); const c = get(); for (let i = 0; i < c; i++) get(); }
    const L = get(); let X = JSON.parse(new TextDecoder().decode(u.subarray(q, q + L)));
    let S, Tr; if (X.v === 2) { S = X.s.la.map((la, i) => [la, X.s.lo[i]]); Tr = X.t.r; } else { S = X.s.map((s) => [s[2], s[3]]); Tr = X.t.map((t) => t[1]); }
    let off = 0;
    for (let r = 0; r < R; r++) { const k = kindOf((X.r[Tr[firstTrip[r]]] || [])[2]); const st = rStops.subarray(off, off + nst[r]); off += nst[r]; if (!k) continue;
      const pp = [...st].map((g) => S[g]).filter((A) => A && (A[0] || A[1])).map((A) => [A[1], A[0]]); /* v429 */
      if (pp.length > 1) { const pkey = k + pp.map((q2) => q2[0].toFixed(5) + ',' + q2[1].toFixed(5)).join(';'); if (!pats.has(pkey)) pats.set(pkey, [k, pp]); }
      for (let j = 0; j + 1 < pp.length; j++) { const a = pp[j], b = pp[j + 1], key = segKey(k, a, b); if (!segs.has(key)) segs.set(key, [k, a, b]); } }
    prog(20, `tracés : parcours lus dans le moteur ${f.name || f.id}`);
    } catch (e) { DIAG.push(`${f.id}/${h} : ${e.message}`); }
  }
}
export async function buildShapes(B, feeds, cc, prog = () => {}, pbf) {
  DIAG.length = 0; const segs = new Map(), pats = new Map(); // clé → [kind, a, b] ; suites d'arrêts (parcours) → [kind, points]
  for (const f of feeds) {
    const mo = await B.get(`idx/${f.id}/meta.json`); if (!mo) { DIAG.push(`${f.id} : meta.json absent`); continue; }
    let meta; try { const { gunzip } = await import('node:zlib'); let u = new Uint8Array(await mo.arrayBuffer());
      if (u[0] === 0x1f && u[1] === 0x8b) u = await new Promise((res, rej) => gunzip(u, (e, b) => (e ? rej(e) : res(b)))); /* v384 */ 
      meta = JSON.parse(new TextDecoder().decode(u)); } catch (e) { console.warn(`tracés : ${f.id} meta illisible (${e.message}), ignorée`); DIAG.push(`${f.id} : meta ${e.message}`); continue; }
    const hb = meta.h?.b || {};
    if (!Object.keys(hb).length && meta.rt) { try { await engineShapes(B, f, meta, segs, pats, prog); } catch (e) { DIAG.push(`${f.id} : ${e.message}`); } continue; }
    if (!Object.keys(hb).length) { DIAG.push(`${f.id} : index sans moteur ni courses (fmt ${meta.fmt}, rt ${meta.rt ? 'oui' : 'non'})`); continue; } // index allégé : parcours lus dans le moteur
    const names = Object.keys(hb); let n = 0, ni = 0;
    // paquets de courses lus en parallèle (32 à la fois) au lieu d'un par un
    await Promise.all(Array.from({ length: 32 }, async () => { while (ni < names.length) { const name = names[ni++];
      const o = await B.get(`idx/${f.id}/o/${hb[name]}.json`).catch(() => null); if (!o) continue;
      let pk; try { const { gunzip } = await import('node:zlib'); let u = new Uint8Array(await o.arrayBuffer());
        if (u[0] === 0x1f && u[1] === 0x8b) u = await new Promise((res, rej) => gunzip(u, (e, b) => (e ? rej(e) : res(b)))); /* v384 */ 
        pk = JSON.parse(new TextDecoder().decode(u)); } catch (e) { if (DIAG.length < 5) DIAG.push(`${f.id}/${name} : ${e.message}`); continue; }
      if (!pk || !Array.isArray(pk.t)) continue;
      for (const t of pk.t) {
        const k = kindOf((pk.r[t[1]] || [])[2]); if (!k) continue;
        // toutes les courses (bus et trains) sont tracées : les tracés des sources relient souvent les arrêts en ligne droite
        const st = t[4], pp = st.map((x) => pk.s[x[0]]).filter(Boolean).map((A) => [A[3], A[2]]);
        if (pp.length > 1) { const pkey = k + pp.map((q) => q[0].toFixed(5) + ',' + q[1].toFixed(5)).join(';'); if (!pats.has(pkey)) pats.set(pkey, [k, pp]); }
        for (let j = 0; j + 1 < st.length; j++) { const A = pk.s[st[j][0]], Z = pk.s[st[j + 1][0]]; if (!A || !Z) continue;
          const a = [A[3], A[2]], b = [Z[3], Z[2]], key = segKey(k, a, b); if (!segs.has(key)) segs.set(key, [k, a, b]); } }
      if (++n % 50 === 0) prog(5 + (n / names.length) * 20, `tracés : lecture des courses ${f.name || f.id} (${n}/${names.length})`); } }));
  }
  if (!segs.size) throw new Error(feeds.length ? 'aucune course lue' + (DIAG.length ? ' (' + DIAG.slice(0, 3).join(' ; ') + ')' : ' : attends la fin de l’indexation de l’horaire puis relance « Mettre à jour »') : 'aucun horaire GTFS installé pour ce pays');
  console.log(`${cc} : tracés — ${pats.size} parcours et ${segs.size} tronçons lus dans le moteur GTFS`); /* v429 : preuve dans le journal, 0 = échec nommé ci-dessus */
  prog(25, `tracés : préparation des cartes routières et ferroviaires`);
  const srv = await routerFor(cc, pbf); if (!srv) throw new Error(`OSRM indisponible pour ${cc} (aucun extrait Geofabrik)`);
  /* v450 : rail indisponible accepté seulement si aucun tronçon ferroviaire à tracer
     (Andorre : bus seuls) ; sinon échec nommé, ancien moteur conservé par geo.mjs. */
  const railSegs = [...segs.values()].filter(([k]) => k === 'R').length;
  if (!srv.rail && railSegs) throw new Error(`OSRM rail indisponible pour ${cc} alors que ${railSegs} tronçons ferroviaires sont à tracer`);
  if (!srv.rail) console.log(`${cc} : aucun tronçon ferroviaire, tracés bus seuls`);
  // test : Genève → Lausanne sur les voies (diagnostic dans le journal)
  if (srv.rail) { const t = await fetch(`${srv.rail}/route/v1/driving/6.1424,46.2104;6.6291,46.5167?overview=false`, { signal: AbortSignal.timeout(30000) }).then((r) => r.text()).catch((e) => 'erreur ' + e.message);
    console.log(`${cc} : test rail Genève → Lausanne : ${String(t).slice(0, 300)}`); }
  // 1) Parcours entiers (tous les arrêts d'une course comme étapes, sans demi-tour aux arrêts) : chaque tronçon suit la route
  //    dans le bon sens, sans boucle autour d'un giratoire ni aller-retour. Un tronçon partagé garde le tracé du 1er parcours (ordre fixe).
  const packs = Array.from({ length: 256 }, () => ({})), best = new Map(), plist = [...pats.entries()].sort((x, y) => (x[0] < y[0] ? -1 : 1));
  let i = 0, done = 0, ok = 0, lastP = 0;
  const keep = (pi, k, a, b, coords, dist) => { if (!coords || coords.length < 2 || !(dist < hav(a, b) * 2.4 + 550 /* v465 : aligné téléphone, giratoires gardés */)) return; /* v442 : boucle/dépassement entre deux arrêts non stocké (Mercier/Bel-Air, Eaux-Vives le 24.12), le téléphone relie alors les deux arrêts */
    const key = segKey(k, a, b), cur = best.get(key); if (!cur || pi < cur[0]) best.set(key, [pi, a, coords]); };
  let skipped = 0; const tShapes = Date.now();
  /* v503 : queue de fin — les derniers parcours bloquaient 5 min (39'011/39'227, 26.12) :
     morceaux de 80 arrêts en tâches indépendantes, plus longs d'abord (équilibrage),
     morceau refusé/figé découpé en deux en parallèle au lieu d'attendre 60 s en série,
     progression aussi sur les parcours sautés (avant : continue sans prog, compteur figé). */
  const tasks = [];
  plist.forEach(([, [k, pts]], pi) => { for (let s0 = 0; s0 < pts.length - 1; s0 += 79) tasks.push([pi, k, pts.slice(s0, s0 + 80)]); });
  tasks.sort((a, b) => b[2].length - a[2].length);
  const patLeft = new Map(); tasks.forEach(([pi]) => patLeft.set(pi, (patLeft.get(pi) || 0) + 1));
  let lastT = 0;
  const tick = (pi) => { const left = patLeft.get(pi) - 1; patLeft.set(pi, left); if (left > 0) return; done++;
    const now = Date.now(); if (done - lastP >= 250 || now - lastT >= 5000 || done === plist.length) { lastP = done; lastT = now;
      prog(30 + (done / plist.length) * 45, `tracés : ${done.toLocaleString('fr-CH')}/${plist.length.toLocaleString('fr-CH')} parcours`); } };
  plist.forEach((_, pi) => { if (!patLeft.has(pi)) { patLeft.set(pi, 1); tick(pi); } });
  const routePart = async (pi, k, part) => {
    let covered = part.length > 1; for (let j = 0; covered && j + 1 < part.length; j++) if (!best.has(segKey(k, part[j], part[j + 1]))) covered = false;
    if (covered) { skipped++; return; }
    const legs = await routeLegs(k === 'C' ? srv.car : srv.rail, part).catch(() => null);
    if (legs) { legs.forEach((L, j) => keep(pi, k, part[j], part[j + 1], L.coords, L.dist)); return; }
    if (part.length <= 2) return; /* tronçon seul : phase 2 */
    const mid = part.length >> 1;
    await Promise.all([routePart(pi, k, part.slice(0, mid + 1)), routePart(pi, k, part.slice(mid))]); };
  const work = async () => { while (i < tasks.length) { const [pi, k, part] = tasks[i++];
    await routePart(pi, k, part); tick(pi); } };
  await Promise.all(Array.from({ length: 24 }, work));
  console.log(`${cc} : tracés parcours en ${Math.round((Date.now() - tShapes) / 1000)} s, ${skipped} morceaux déjà couverts sautés sans appel OSRM`); /* v425 */
  // 2) Tronçons restés sans tracé (parcours refusé par OSRM) : un par un
  const rest = [...segs.entries()].filter(([key]) => !best.has(key)); i = 0;
  let done2 = 0, last2 = 0; /* v505 : battement de progression (phase muette = statut gelé, 26.12) */
  const work2 = async () => { while (i < rest.length) { const [, [k, a, b]] = rest[i++];
    const r = await routeLine(k === 'C' ? srv.car : srv.rail, [a, b]).catch(() => null); if (r) keep(1e9, k, a, b, r.coords, r.dist);
    if (++done2 - last2 >= 250 || done2 === rest.length) { last2 = done2; prog(76 + (done2 / Math.max(1, rest.length)) * 8, `tracés : tronçons restants ${done2.toLocaleString('fr-CH')}/${rest.length.toLocaleString('fr-CH')}`); } } };
  await Promise.all(Array.from({ length: 24 }, work2)); /* v503 : 24, OSRM a nproc fils, 48 requêtes géantes se marchaient dessus */
  // 3) Tronçons de bus trop longs (arrêt accroché à une petite rue voisine → détour) : on essaie les 3 routes les plus proches
  //    de chaque arrêt et on garde le chemin le plus court
  { const plen = (c) => { let L = 0; for (let j = 1; j < c.length; j++) L += hav(c[j - 1], c[j]); return L; };
    const near = async (p) => { const r = await fetch(`${srv.car}/nearest/v1/driving/${p[0].toFixed(6)},${p[1].toFixed(6)}?number=3`, { signal: AbortSignal.timeout(10000) }) /* v503 */.then((x) => x.json()).catch(() => null);
      return (r?.waypoints || []).filter((w) => w.distance < 50).map((w) => w.location); };
    // tous les tronçons de bus qui ne vont pas à peu près tout droit (plus de 5 % + 15 m au-delà de la distance directe)
    const bad = [...best.entries()].filter(([key, [, a, coords]]) => key[0] === 'C' && segs.get(key) && plen(coords) > hav(a, segs.get(key)[2]) * 1.05 + 15);
    let fixed = 0, done3 = 0, last3 = 0; i = 0; /* v505 : battement */
    const work3 = async () => { while (i < bad.length) { const [key, v] = bad[i++], [, a, b] = segs.get(key);
      if (++done3 - last3 >= 250 || done3 === bad.length) { last3 = done3; prog(84 + (done3 / Math.max(1, bad.length)) * 6, `tracés : raccourcissement ${done3.toLocaleString('fr-CH')}/${bad.length.toLocaleString('fr-CH')}`); }
      /* v425 : avant, jusqu'à 18 appels OSRM en série par tronçon (2 nearest + 16 routes + libre) ;
         maintenant nearest en parallèle, toutes les combinaisons et le chemin libre en parallèle */
      const [na, nb, f] = await Promise.all([near(a), near(b), srv.free ? routeLine(srv.free, [a, b]).catch(() => null) : null]);
      const A = [a, ...na], Bq = [b, ...nb]; let bestC = v[2], bestL = plen(v[2]);
      const combos = []; for (const p of A) for (const q of Bq) if (p !== a || q !== b) combos.push([p, q]);
      for (const r of await Promise.all(combos.map(([p, q]) => routeLine(srv.car, [p, q]).catch(() => null))))
        if (r && r.coords.length > 1 && r.dist < bestL - 10) { bestL = r.dist; bestC = r.coords; }
      // détour causé par un sens unique ou une interdiction de tourner (souvent levés pour les bus sans que ce soit indiqué) : chemin libre gardé s'il est nettement plus court
      if (f && f.coords.length > 1 && f.dist < bestL * 0.8 - 30) { bestL = f.dist; bestC = f.coords; }
      if (bestC !== v[2]) { best.set(key, [v[0], a, bestC]); fixed++; } } };
    await Promise.all(Array.from({ length: 24 }, work3));
    console.log(`${cc} : ${fixed}/${bad.length} tronçons de bus raccourcis (arrêt accroché à la mauvaise rue)`); }
  // Section « tracés » du moteur adresses & lieux (plus de fichiers sh/ séparés) : colonnes compactes
  //   n · écarts d'empreintes (triées) · nombre de points · points en entiers 1e-5° (écart à l'arrêt de départ puis au point précédent)
  const list = [...segs.keys()], rows = [];
  /* aller et retour sur la même route : un seul des deux sens est gardé (le téléphone lit l'autre à l'envers) */
  const revKey = (key) => { const m = /^([A-Z])([^;]+);(.+)$/.exec(key); return m ? m[1] + m[3] + ';' + m[2] : null; };
  const len = (c) => { let L = 0; for (let i = 1; i < c.length; i++) L += hav(c[i - 1], c[i]); return L; };
  const at0 = (c, f) => { const L = len(c) * f; let s = 0; for (let i = 1; i < c.length; i++) { const d = hav(c[i - 1], c[i]); if (s + d >= L) { const t = d ? (L - s) / d : 0; return [c[i - 1][0] + (c[i][0] - c[i - 1][0]) * t, c[i - 1][1] + (c[i][1] - c[i - 1][1]) * t]; } s += d; } return c[c.length - 1]; };
  /* même route seulement si CHAQUE point d'un sens est à moins de 5 m de l'autre sens (et inversement) : un rond-point, une boucle,
     deux chaussées séparées ou un sens unique (écarts de 10 m et plus) gardent leurs deux tracés → toujours du bon côté */
  const dSeg = (p, a, b) => { const r = Math.PI / 180, kx = Math.cos(p[1] * r) * 111320, ky = 111320, ax = (a[0] - p[0]) * kx, ay = (a[1] - p[1]) * ky, bx = (b[0] - p[0]) * kx, by = (b[1] - p[1]) * ky, dx = bx - ax, dy = by - ay, L = dx * dx + dy * dy; let t = L ? -(ax * dx + ay * dy) / L : 0; t = t < 0 ? 0 : t > 1 ? 1 : t; return Math.hypot(ax + t * dx, ay + t * dy); };
  const near = (A, Bp, tol) => { for (const p of A) { let m = Infinity; for (let i = 1; i < Bp.length && m > tol; i++) m = Math.min(m, dSeg(p, Bp[i - 1], Bp[i])); if (m > tol) return false; } return true; };
  const bbox = (c) => { let a = 1e9, b = -1e9, d = 1e9, e = -1e9; for (const p of c) { if (p[0] < a) a = p[0]; if (p[0] > b) b = p[0]; if (p[1] < d) d = p[1]; if (p[1] > e) e = p[1]; } return [a, b, d, e]; };
  const same = (c1, c2r) => { const l1 = len(c1), l2 = len(c2r); if (!l1 || Math.abs(l1 - l2) > Math.max(20, 0.02 * l1)) return false;
    const A = bbox(c1), Bq = bbox(c2r), T = 6e-5; /* v502 : rejet rapide par boîte englobante (~6 m) avant le test point à point O(n·m) */
    if (Math.abs(A[0] - Bq[0]) > T || Math.abs(A[1] - Bq[1]) > T || Math.abs(A[2] - Bq[2]) > T || Math.abs(A[3] - Bq[3]) > T) return false;
    return near(c1, c2r, 5) && near(c2r, c1, 5); };
  let twin = 0, twinN = 0;
  for (const [key, [, a, coords]] of best) { if (++twinN % 5000 === 0) prog(90, `tracés : déduplication aller/retour ${twinN.toLocaleString('fr-CH')}/${best.size.toLocaleString('fr-CH')}`); /* v505 */
    const rk = revKey(key), o = rk && best.get(rk);
    if (o && rk < key && same(coords, o[2].slice().reverse())) { twin++; continue; } // l'autre sens (déjà gardé) sert pour celui-ci
    const pts = coords.filter((p,i)=>!i||p[0]!==coords[i-1][0]||p[1]!==coords[i-1][1]); rows.push([fnv(key), a, pts]); ok++; } // v470 : géométrie routée exacte, tous les sommets OSM gardés (aucune simplification, doublons exacts seuls retirés)
  console.log(`${cc} : ${twin} tronçons retour identiques à l'aller (non stockés)`);
  rows.sort((x, y) => x[0] - y[0]);
  const sec = encShapes(rows);
  /* v429 : anciens paquets sh/ supprimés par geo.mjs après écriture réussie du moteur */
  console.log(`${cc} : ${ok}/${list.length} tronçons tracés (OSRM)`);
  { const n = { C: [0, 0], R: [0, 0] }; for (const [key, [k]] of segs) { n[k][1]++; if (best.has(key)) n[k][0]++; }
    console.log(`${cc} : bus ${n.C[0]}/${n.C[1]}, trains ${n.R[0]}/${n.R[1]} tronçons tracés`); }
  const stops = []; for (const [, a, b] of segs.values()) stops.push(a, b); // arrêts (pour ne garder que les chemins à pied utiles)
  return { segs: ok, total: list.length, bytes: 0, sec, stops, rows }; /* v429 : total pour le journal/contrôles */
}

// Section « tracés » du moteur (lignes : [empreinte, arrêt de départ, points])
export function encShapes(rows) {
  // Un membre par tronçon (comme pfaedle) : index empreintes→longueurs, puis segments séparés.
  // Le téléphone télécharge l'index, puis par Range uniquement les tronçons du parcours.
  rows = rows.slice().sort((x, y) => x[0] - y[0]);
  const W = () => { let b = new Uint8Array(1 << 16), n = 0; const g = (k) => { if (n + k > b.length) { const nb = new Uint8Array(Math.max(b.length * 2, n + k)); nb.set(b.subarray(0, n)); b = nb; } };
    return { put(x) { g(5); x >>>= 0; while (x > 127) { b[n++] = (x & 127) | 128; x >>>= 7; } b[n++] = x; }, zz(x) { this.put((x << 1) ^ (x >> 31)); }, out: () => b.slice(0, n) }; };
  const segs = rows.map(([h, a, pts]) => { const C = W(); C.put(pts.length); let pl = Math.round(a[1] * 1e5), pn = Math.round(a[0] * 1e5);
    for (const [lo, la] of pts) { const x = Math.round(la * 1e5), y = Math.round(lo * 1e5); C.zz(x - pl); C.zz(y - pn); pl = x; pn = y; } return C.out(); });
  return { hashes: rows.map((r) => r[0]), segs }; // index construit après compression (longueurs compressées)
}
