// Lecture d'un GTFS (zip) stocké dans R2 et construction d'un index compact.
// Lecture par plages (range) : le zip n'est jamais chargé entièrement en mémoire.

async function rng(B, key, offset, length) {
  const o = await B.get(key, { range: { offset, length } });
  return new Uint8Array(await o.arrayBuffer());
}

export async function zipEntries(B, key) {
  const head = await B.head(key);
  if (!head) throw new Error('zip absent');
  const size = head.size, n = Math.min(size, 65557);
  const tail = await rng(B, key, size - n, n);
  const dv = new DataView(tail.buffer);
  let e = -1;
  for (let i = n - 22; i >= 0; i--) if (dv.getUint32(i, true) === 0x06054b50) { e = i; break; }
  if (e < 0) throw new Error('zip invalide');
  let count = dv.getUint16(e + 10, true), cdSize = dv.getUint32(e + 12, true), cdOff = dv.getUint32(e + 16, true);
  if (cdOff === 0xffffffff || count === 0xffff) { // ZIP64
    const l = e - 20;
    if (l < 0 || dv.getUint32(l, true) !== 0x07064b50) throw new Error('zip64 invalide');
    const rec = await rng(B, key, Number(dv.getBigUint64(l + 8, true)), 56);
    const rv = new DataView(rec.buffer);
    count = Number(rv.getBigUint64(32, true)); cdSize = Number(rv.getBigUint64(40, true)); cdOff = Number(rv.getBigUint64(48, true));
  }
  const cd = await rng(B, key, cdOff, cdSize), v = new DataView(cd.buffer), td = new TextDecoder(), out = {};
  let p = 0;
  for (let k = 0; k < count && p + 46 <= cd.length; k++) {
    const method = v.getUint16(p + 10, true);
    let csize = v.getUint32(p + 20, true), usize = v.getUint32(p + 24, true), lo = v.getUint32(p + 42, true);
    const nl = v.getUint16(p + 28, true), xl = v.getUint16(p + 30, true), cl = v.getUint16(p + 32, true);
    const name = td.decode(cd.subarray(p + 46, p + 46 + nl));
    let x = p + 46 + nl; const xe = x + xl;
    while (x + 4 <= xe) {
      const id = v.getUint16(x, true), sz = v.getUint16(x + 2, true);
      if (id === 1) {
        let q = x + 4;
        if (usize === 0xffffffff) { usize = Number(v.getBigUint64(q, true)); q += 8; }
        if (csize === 0xffffffff) { csize = Number(v.getBigUint64(q, true)); q += 8; }
        if (lo === 0xffffffff) lo = Number(v.getBigUint64(q, true));
      }
      x += 4 + sz;
    }
    out[name.split('/').pop()] = { method, csize, lo };
    p = xe + cl;
  }
  return out;
}

async function fileStream(B, key, e) {
  const h = await rng(B, key, e.lo, 30), v = new DataView(h.buffer);
  const start = e.lo + 30 + v.getUint16(26, true) + v.getUint16(28, true);
  const o = await B.get(key, { range: { offset: start, length: e.csize } });
  return e.method === 8 ? o.body.pipeThrough(new DecompressionStream('deflate-raw')) : o.body;
}

function parseLine(l) {
  if (l.indexOf('"') < 0) return l.split(',');
  const f = []; let cur = '', q = false;
  for (let i = 0; i < l.length; i++) {
    const ch = l[i];
    if (q) { if (ch === '"') { if (l[i + 1] === '"') { cur += '"'; i++; } else q = false; } else cur += ch; }
    else if (ch === '"') q = true; else if (ch === ',') { f.push(cur); cur = ''; } else cur += ch;
  }
  f.push(cur); return f;
}

// Appelle cb(champs, index_colonnes) pour chaque ligne
async function rows(stream, cb) {
  const rd = stream.pipeThrough(new TextDecoderStream()).getReader();
  let buf = '', c = null;
  const line = (l) => {
    if (l.endsWith('\r')) l = l.slice(0, -1);
    if (!l) return;
    const f = parseLine(l);
    if (!c) { c = {}; f.forEach((h, i) => (c[h.replace(/^﻿/, '').trim()] = i)); return; }
    cb(f, c);
  };
  for (;;) {
    const { value, done } = await rd.read();
    if (value) buf += value;
    let i;
    while ((i = buf.indexOf('\n')) >= 0) { line(buf.slice(0, i)); buf = buf.slice(i + 1); }
    if (done) { if (buf) line(buf); break; }
  }
}

const hms = (s) => { const p = (s || '').trim().split(':'); return p.length < 3 ? -1 : +p[0] * 3600 + +p[1] * 60 + +p[2]; };
// grid = nombre de dalles par degré (20 dans les anciens index, 10 maintenant : 4× moins de fichiers)
export const GRID = 10;
export const tileKey = (lat, lon, grid = 20) => Math.floor(lat * grid) + '_' + Math.floor(lon * grid);
export const BUCKET_SIZE = 128; // petits paquets de courses : lecture rapide

// Les gros fichiers (> 30 Mo compressés) sont indexés un par un, même si plusieurs sources tournent en parallèle
let heavyChain = Promise.resolve();
export async function buildIndex(B, f, progress = async () => {}) {
  const size = (await B.head('gtfs/' + f.id + '.zip'))?.size || 0;
  if (size <= 30e6) return buildIndexInner(B, f, progress);
  const prev = heavyChain; let release; heavyChain = new Promise((ok) => (release = ok));
  try {
    await prev; // attend la fin du gros fichier précédent
    return await buildIndexInner(B, f, progress);
  } finally { release(); }
}
const GZ7 = new TextEncoder().encode('gz7|');
// Au plus 64 envois R2 en cours à la fois (les autres attendent ici, pas dans la file des connexions : sinon délai dépassé)
let busy7 = 0; const wait7 = [];
const slot7 = () => (busy7 < 64 ? (busy7++, Promise.resolve()) : new Promise((r) => wait7.push(r)));
const free7 = () => { const r = wait7.shift(); if (r) r(); else busy7--; };
const concat7 = (raw) => { const u = new Uint8Array(GZ7.length + raw.length); u.set(GZ7); u.set(raw, GZ7.length); return u; };
let zlib7 = null;
let crypto7 = null;
async function sha7(u) { // empreinte : module natif sous Node (plus rapide), Web Crypto ailleurs
  if (typeof process !== 'undefined' && process.versions?.node) { crypto7 ||= await import('node:' + 'crypto'); return crypto7.createHash('sha1').update(GZ7).update(u).digest().subarray(0, 8); }
  return new Uint8Array(await crypto.subtle.digest('SHA-1', concat7(u))).subarray(0, 8);
}
// Moteur rapide : Brotli niveau max (≈ 20 % plus petit que gzip) quand l'indexation tourne sur GitHub (Node) ; gzip sinon
/* v381 : Brotli 11 en parallèle, au plus 8 compressions à la fois toutes sources
   et régions confondues (threadpool Node), au lieu d'une seule en série. */
let brBusy = 0; const brWait = [];
const brSlot = () => (brBusy < 8 ? (brBusy++, Promise.resolve()) : new Promise((r) => brWait.push(r)));
const brFree = () => { const r = brWait.shift(); if (r) r(); else brBusy--; };
async function packEngine(raw) {
  if (typeof process !== 'undefined' && process.versions?.node) { zlib7 ||= await import('node:' + 'zlib'); const Z = zlib7.constants;
    await brSlot();
    try { return await new Promise((res, rej) => zlib7.brotliCompress(raw, { params: { [Z.BROTLI_PARAM_QUALITY]: 11, [Z.BROTLI_PARAM_LGWIN]: 24, [Z.BROTLI_PARAM_SIZE_HINT]: raw.length } }, (e, b) => (e ? rej(e) : res({ b: new Uint8Array(b.buffer, b.byteOffset, b.length), enc: 'br' })))); }
    finally { brFree(); } }
  return { b: await gzip7(raw), enc: 'gzip' };
}
/* v381 : exécute fn sur chaque élément, au plus n à la fois, ordre des résultats gardé */
async function pool7(items, n, fn) {
  const out = new Array(items.length); let nx = 0;
  await Promise.all([...Array(Math.min(n, items.length || 1))].map(async () => { while (nx < items.length) { const i = nx++; out[i] = await fn(items[i], i); } }));
  return out;
}
// Fichiers d'index : Brotli niveau max sous Node (GitHub) ; gzip sinon
async function pack7(raw) {
  if (typeof process !== 'undefined' && process.versions?.node) { zlib7 ||= await import('node:' + 'zlib'); const Z = zlib7.constants, u = typeof raw === 'string' ? new TextEncoder().encode(raw) : raw;
    return new Promise((res, rej) => zlib7.brotliCompress(u, { params: { [Z.BROTLI_PARAM_QUALITY]: 11, [Z.BROTLI_PARAM_LGWIN]: 24, [Z.BROTLI_PARAM_SIZE_HINT]: u.length } }, (e, b) => (e ? rej(e) : res({ b: new Uint8Array(b.buffer, b.byteOffset, b.length), enc: 'br' })))); }
  return { b: await gzip7(raw), enc: 'gzip' };
}
async function gzip7(raw) { // sous Node : compression en parallèle sur tous les cœurs (sans bloquer les envois), niveau 9 (fichiers plus petits sur R2)
  if (typeof process !== 'undefined' && process.versions?.node) { zlib7 ||= await import('node:' + 'zlib'); return new Promise((res, rej) => zlib7.gzip(raw, { level: 9, memLevel: 9 }, (e, b) => (e ? rej(e) : res(new Uint8Array(b.buffer, b.byteOffset, b.length))))); }
  return new Uint8Array(await new Response(new Blob([raw]).stream().pipeThrough(new CompressionStream('gzip'))).arrayBuffer());
}
async function buildIndexInner(B, f, progress) {
  const key = 'gtfs/' + f.id + '.zip';
  const ents = await zipEntries(B, key);
  const read = async (n, cb) => { if (ents[n]) await rows(await fileStream(B, key, ents[n]), cb); };

  await progress(20, 'Lecture des arrêts et lignes', null, { phase: 'indexation' });
  let tz = 'Europe/Zurich'; const agencies = {};
  await read('agency.txt', (r, c) => { agencies[r[c.agency_id] || ''] = r[c.agency_name] || ''; if (r[c.agency_timezone]) tz = r[c.agency_timezone]; });

  const routeIds = [], routes = [], rIdx = {};
  await read('routes.txt', (r, c) => {
    rIdx[r[c.route_id]] = routes.length; routeIds.push(r[c.route_id]);
    routes.push([r[c.route_short_name] || '', r[c.route_long_name] || '', +r[c.route_type] || 3, r[c.route_color] || '', r[c.route_text_color] || '', r[c.agency_id] || '']);
  });

  const cal = {}, DAYS = ['monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday', 'sunday'];
  await read('calendar.txt', (r, c) => { let m = 0; DAYS.forEach((d, i) => { if (r[c[d]] === '1') m |= 1 << i; }); cal[r[c.service_id]] = [m, +r[c.start_date], +r[c.end_date]]; });
  const cd = {};
  await read('calendar_dates.txt', (r, c) => { const s = r[c.service_id]; (cd[s] = cd[s] || [[], []])[r[c.exception_type] === '1' ? 0 : 1].push(+r[c.date]); });

  const stops = [], sIdx = {};
  const parOf = []; // gare (parent_station) de chaque arrêt / quai
  await read('stops.txt', (r, c) => {
    const lt = +r[c.stop_lat], ln = +r[c.stop_lon];
    if ((!lt && !ln) || (r[c.location_type] && r[c.location_type] !== '0')) return;
    sIdx[r[c.stop_id]] = stops.length; parOf.push(r[c.parent_station] || '');
    stops.push([r[c.stop_id], r[c.stop_name] || '', +lt.toFixed(5), +ln.toFixed(5), r[c.platform_code] || '']); // ~1 m près : fichiers plus légers
  });

  // Temps de changement officiels (transfers.txt) : dans une même gare (from = to) ou entre deux arrêts
  const chgAt = new Map(), chgPair = new Map();
  await read('transfers.txt', (r, c) => { const a = r[c.from_stop_id], b = r[c.to_stop_id], ty = r[c.transfer_type], t = +r[c.min_transfer_time] || 0; if (!a || !b || ty === '3' || !t) return;
    if (a === b) chgAt.set(a, Math.max(chgAt.get(a) || 0, t)); else chgPair.set(a + '|' + b, Math.max(chgPair.get(a + '|' + b) || 0, t)); });
  const svcs = [], svIdx = {}, heads = [], hIdx = {}, trips = [], tIdx = new Map();
  const si = (s) => (svIdx[s] ??= svcs.push(s) - 1), hi = (h) => (hIdx[h] ??= heads.push(h) - 1);
  const shIdx = new Map(); let nSh = 0; // shape_id → numéro (tracés réels, shapes.txt)
  await read('trips.txt', (r, c) => {
    const ri = rIdx[r[c.route_id]]; if (ri == null) return;
    tIdx.set(r[c.trip_id], trips.length);
    const sh = c.shape_id != null && r[c.shape_id] ? (shIdx.get(r[c.shape_id]) ?? (shIdx.set(r[c.shape_id], nSh), nSh++)) : -1;
    trips.push([r[c.trip_id], ri, si(r[c.service_id]), hi(r[c.trip_headsign] || ''), sh, +(r[c.direction_id] || 0)]);
  });
  // Format 9 : courses rangées PAR LIGNE (ligne, sens, tracé, destination) : les paquets de courses contiennent
  // les courses d'une même ligne, le téléphone charge une ligne entière en un fichier au lieu d'un fichier par course
  trips.sort((a, b) => a[1] - b[1] || a[5] - b[5] || a[4] - b[4] || a[3] - b[3]);
  for (const t of trips) t.length = 5;
  tIdx.clear(); trips.forEach((t, i) => tIdx.set(t[0], i));

  // Tracés (shapes.txt) : simplifiés (≈ 4 m) et encodés, rangés par paquets de 64 tracés
  const shapes = new Array(nSh).fill(null);
  if (nSh && ents['shapes.txt']) {
    await progress(25, 'Lecture des tracés (shapes)');
    // Points rangés dans des tableaux typés (le fichier n'est pas forcément trié par tracé)
    let pc = 1 << 18, np = 0, pS = new Int32Array(pc), pQ = new Int32Array(pc), pA = new Int32Array(pc), pO = new Int32Array(pc);
    const growP = () => { pc *= 2; const g2 = (x) => { const y = new Int32Array(pc); y.set(x); return y; }; pS = g2(pS); pQ = g2(pQ); pA = g2(pA); pO = g2(pO); };
    await read('shapes.txt', (r, c) => {
      const k = shIdx.get(r[c.shape_id]); if (k == null) return;
      const la = +r[c.shape_pt_lat], lo = +r[c.shape_pt_lon]; if (!la && !lo) return;
      if (np === pc) growP();
      pS[np] = k; pQ[np] = +r[c.shape_pt_sequence] || 0; pA[np] = Math.round(la * 1e6); pO[np] = Math.round(lo * 1e6); np++;
    });
    const cnt = new Int32Array(nSh + 1); for (let i = 0; i < np; i++) cnt[pS[i] + 1]++;
    for (let i = 0; i < nSh; i++) cnt[i + 1] += cnt[i];
    const ordP = new Int32Array(np), fill = cnt.slice(); for (let i = 0; i < np; i++) ordP[fill[pS[i]]++] = i;
    for (let k = 0; k < nSh; k++) {
      const a = cnt[k], b = cnt[k + 1]; if (b - a < 2) continue;
      const idx = Array.from(ordP.subarray(a, b)).sort((x, y) => pQ[x] - pQ[y]);
      shapes[k] = encPoly5(simplify(idx.map((i) => [pO[i] / 1e6, pA[i] / 1e6]), 0.00004));
    }
  }

  // Horaires d'arrêt rangés dans des tableaux typés (≈ 20 octets par ligne au lieu de ≈ 150) :
  // indispensable pour les gros flux nationaux (dizaines de millions de lignes)
  await progress(30, 'Lecture des horaires (stop_times)');
  let cap = 1 << 20, N = 0;
  let cT = new Int32Array(cap), cS = new Int32Array(cap), cA = new Int32Array(cap), cD = new Int32Array(cap), cQ = new Int32Array(cap);
  const grow = () => {
    cap *= 2;
    const g2 = (x) => { const y = new Int32Array(cap); y.set(x); return y; };
    cT = g2(cT); cS = g2(cS); cA = g2(cA); cD = g2(cD); cQ = g2(cQ);
  };
  let tick = 0;
  await read('stop_times.txt', (r, c) => {
    const t = tIdx.get(r[c.trip_id]), s = sIdx[r[c.stop_id]];
    if (t == null || s == null) return;
    if (N === cap) grow();
    const a = hms(r[c.arrival_time]), d = hms(r[c.departure_time]);
    cT[N] = t; cS[N] = s; cA[N] = a < 0 ? d : a; cD[N] = d < 0 ? a : d; cQ[N] = +r[c.stop_sequence] || 0; N++;
    if (++tick % 2000000 === 0) progress(30 + Math.min(20, Math.round(tick / 2e6)), 'Lecture des horaires (' + Math.round(tick / 1e6) + ' M lignes)').catch(() => {});
  });
  tIdx.clear();

  // Regroupement par course (tri par comptage) puis tri par stop_sequence à l'intérieur de chaque course
  await progress(52, 'Tri des horaires');
  const nT = trips.length, start = new Int32Array(nT + 1);
  for (let i = 0; i < N; i++) start[cT[i] + 1]++;
  for (let t = 0; t < nT; t++) start[t + 1] += start[t];
  const ord = new Int32Array(N), fill = start.slice(0, nT);
  for (let i = 0; i < N; i++) ord[fill[cT[i]]++] = i;
  for (let t = 0; t < nT; t++) {
    const s0 = start[t], s1 = start[t + 1];
    if (s1 - s0 > 1) ord.subarray(s0, s1).sort((x, y) => cQ[x] - cQ[y]);
    // Interpolation des heures manquantes (arrêts sans heure)
    for (let k = s0; k < s1; k++) if (cD[ord[k]] < 0) {
      let j = k; while (j < s1 && cD[ord[j]] < 0) j++;
      const pa = k > s0 ? ord[k - 1] : -1, pb = j < s1 ? ord[j] : -1;
      for (let m = k; m < j; m++) {
        const v = pa >= 0 && pb >= 0 ? Math.round(cD[pa] + ((cA[pb] - cD[pa]) * (m - k + 1)) / (j - k + 1)) : pa >= 0 ? cD[pa] : pb >= 0 ? cA[pb] : 0;
        cA[ord[m]] = cD[ord[m]] = v;
      }
      k = j;
    }
  }

  // Dalles géographiques : chaque dalle est autonome (ses arrêts, ses départs, les lignes et destinations utilisées)
  const tileIds = {}, tileKeys = [], stopTile = new Int32Array(stops.length);
  stops.forEach((s, i) => { const k = tileKey(s[2], s[3], GRID); stopTile[i] = tileIds[k] ??= tileKeys.push(k) - 1; });
  const nTiles = tileKeys.length, tStart = new Int32Array(nTiles + 1);
  for (let k = 0; k < N; k++) tStart[stopTile[cS[ord[k]]] + 1]++;
  for (let x = 0; x < nTiles; x++) tStart[x + 1] += tStart[x];
  const tItems = new Int32Array(N), tFill = tStart.slice(0, nTiles); // positions dans « ord »
  for (let k = 0; k < N; k++) tItems[tFill[stopTile[cS[ord[k]]]]++] = k;
  const tripOf = new Int32Array(N); // course de chaque position de « ord »
  for (let t = 0; t < nT; t++) tripOf.fill(t, start[t], start[t + 1]);
  const stopsOfTile = Array.from({ length: nTiles }, () => []);
  stops.forEach((s, i) => stopsOfTile[stopTile[i]].push(i));

  // Calendrier : pour chaque jour, les services actifs sous forme de bits (quelques Ko par mois)
  await progress(56, 'Calendrier');
  const S = svcs.length, ymdNum = (d) => d.getUTCFullYear() * 10000 + (d.getUTCMonth() + 1) * 100 + d.getUTCDate();
  const today = new Date(), dFrom = new Date(Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), today.getUTCDate() - 3)), dTo = new Date(dFrom.getTime() + 400 * 864e5);
  const cdS = {}; for (const [k, v] of Object.entries(cd)) cdS[k] = [new Set(v[0]), new Set(v[1])];
  const months = {};
  const b64 = (bytes) => { let s = ''; for (let i = 0; i < bytes.length; i += 8192) s += String.fromCharCode.apply(null, bytes.subarray(i, i + 8192)); return btoa(s); };
  for (let d = new Date(dFrom); d <= dTo; d = new Date(d.getTime() + 864e5)) {
    const ymd = ymdNum(d), wd = (d.getUTCDay() + 6) % 7, bits = new Uint8Array((S + 7) >> 3);
    let any = false;
    for (let x = 0; x < S; x++) {
      const id = svcs[x], e = cdS[id], c = cal[id];
      let on = false;
      if (e && e[1].has(ymd)) on = false; else if (e && e[0].has(ymd)) on = true; else if (c && ymd >= c[1] && ymd <= c[2] && (c[0] & (1 << wd))) on = true;
      if (on) { bits[x >> 3] |= 1 << (x & 7); any = true; }
    }
    if (any) (months[String(ymd).slice(0, 6)] ||= {})[String(ymd).slice(6)] = b64(bits);
  }

  await progress(58, 'Écriture de l’index', null, { phase: 'écriture index' });
  let wb = 0, skipped = 0, written = 0; // octets écrits (affichage en direct du stockage), fichiers inchangés non renvoyés
  // Mise à jour incrémentale : chaque fichier est rangé sous l'empreinte de son contenu (idx/<id>/o/<empreinte>.json).
  // Un fichier identique à la version précédente a la même empreinte : il n'est pas renvoyé.
  const have = new Set(); { let cur; do { const l = await B.list({ prefix: `idx/${f.id}/o/`, cursor: cur, limit: 1000 }); l.objects.forEach((o) => have.add(o.key)); cur = l.truncated ? l.cursor : null; } while (cur); }
  const HX = { t: {}, b: {}, c: {}, sh: {}, D: {} }, used = new Set();
  const SLIM = f.slim !== false; // index allégé : seulement le moteur (+ tracés, recherche, meta) ; plus de fichiers de secours sur R2
  const putObj = async (kind, name, body) => {
    if (SLIM && (kind === 't' || kind === 'b' || kind === 'D' || kind === 'c')) return;
    // format 7 : fichiers compressés (gzip, décompressés par le navigateur) ; départs en binaire brut
    const raw = typeof body === 'string' ? new TextEncoder().encode(body) : body;
    const d = await sha7(raw);
    const NODE7 = typeof process !== 'undefined' && !!process.versions?.node, h = [...d.slice(0, 8)].map((x) => x.toString(16).padStart(2, '0')).join('') + (NODE7 ? 'b' : ''), key = `idx/${f.id}/o/${h}.json`;
    HX[kind][name] = h; used.add(key);
    if (have.has(key)) { skipped++; return; }
    const pk7 = await pack7(raw), gz = pk7.b;
    have.add(key); wb += gz.length; written++; await slot7(); try { await B.put(key, gz, { httpMetadata: { contentType: typeof body === 'string' ? 'application/json' : 'application/octet-stream', contentEncoding: pk7.enc, cacheControl: 'public, max-age=31536000, immutable' } }); } finally { free7(); }
  };
  const v = Date.now().toString(36), pre = `idx/${f.id}/${v}/`;
  const R = (ri) => routes[ri], H = (hi) => heads[hi];
  // Les fichiers sont construits au moment de l'envoi : la mémoire reste faible
  const jobs = [];
  // Format 6 : la dalle ne contient que les arrêts (petite) ; les passages de chaque arrêt sont dans un fichier à part,
  // en binaire (7 entiers par passage, triés par heure) : léger à charger, même pour une grande gare, et très peu de mémoire
  const i32b64 = (a) => { const u = new Uint8Array(a.buffer, a.byteOffset, a.byteLength); if (typeof Buffer !== 'undefined') return Buffer.from(u).toString('base64'); let s = ''; for (let i = 0; i < u.length; i += 8192) s += String.fromCharCode.apply(null, u.subarray(i, i + 8192)); return btoa(s); };
  for (let x = 0; x < nTiles; x++) jobs.push(async () => {
    const t = { s: {}, r: {}, h: {}, n: {}, o: {} }, per = new Map();
    for (const i of stopsOfTile[x]) t.s[i] = stops[i];
    for (let q = tStart[x]; q < tStart[x + 1]; q++) {
      const k = tItems[q], i = ord[k], ti = tripOf[k], p = k - start[ti], last = k === start[ti + 1] - 1, tr = trips[ti];
      let a = per.get(cS[i]); if (!a) per.set(cS[i], (a = []));
      a.push(last ? cA[i] : cD[i], ti, p, tr[2], tr[1], tr[3], last ? 1 : 0);
      t.r[tr[1]] ||= R(tr[1]); if (!(tr[3] in t.h)) t.h[tr[3]] = H(tr[3]);
    }
    // Format 8 : les départs de TOUS les arrêts de la dalle dans un seul fichier binaire (avant : un fichier par arrêt).
    // La dalle indique pour chaque arrêt où commencent ses départs (o[g] = [début, nombre]) : le téléphone lit 1 fichier au lieu de dizaines.
    let tot = 0; for (const a of per.values()) tot += a.length;
    const pack = new Int32Array(tot); let off = 0;
    for (const [g, a] of per) {
      const n = a.length / 7, idx = Array.from({ length: n }, (_, j) => j).sort((u, v) => a[u * 7] - a[v * 7]);
      idx.forEach((j, o) => { for (let c = 0; c < 7; c++) pack[(off + o) * 7 + c] = a[j * 7 + c]; });
      t.n[g] = n; t.o[g] = [off, n]; off += n;
    }
    if (tot) await putObj('D', tileKeys[x], new Uint8Array(pack.buffer));
    return putObj('t', tileKeys[x], JSON.stringify(t));
  });
  for (let b = 0; b * BUCKET_SIZE < nT; b++) jobs.push(() => {
    const out = { t: [], s: {}, r: {}, h: {} };
    for (let t = b * BUCKET_SIZE; t < Math.min(nT, (b + 1) * BUCKET_SIZE); t++) {
      const st = [], tr = trips[t];
      for (let k = start[t]; k < start[t + 1]; k++) { const i = ord[k], s = cS[i]; st.push([s, cA[i], cD[i], cQ[i]]); out.s[s] ||= [...stops[s], tileKeys[stopTile[s]]]; }
      out.t.push([tr[0], tr[1], tr[2], tr[3], st, tr[4] >= 0 && shapes[tr[4]] ? tr[4] : -1]);
      out.r[tr[1]] ||= R(tr[1]); if (!(tr[3] in out.h)) out.h[tr[3]] = H(tr[3]);
    }
    return putObj('b', b, JSON.stringify(out));
  });
  for (let b = 0; b * 64 < shapes.length; b++) jobs.push(() => {
    const o = {}; for (let i = b * 64; i < Math.min(shapes.length, (b + 1) * 64); i++) if (shapes[i]) o[i] = shapes[i];
    if (!Object.keys(o).length) return null;
    return putObj('sh', b, JSON.stringify(o));
  });
  for (const [ym, days] of Object.entries(months)) jobs.push(() => putObj('c', ym, JSON.stringify(days)));
  const tiles = Object.fromEntries(tileKeys.map((k, x) => [k, stopsOfTile[x].length > 0]).filter((e) => e[1]));
  const total = jobs.length, PAR = typeof process !== 'undefined' && process.versions?.node ? (+process.env.UPLOAD_PAR || 48) : 4; // envois simultanés (8 sur GitHub : chaque dalle est construite en mémoire)
  let n = 0, next = 0, stop = false, reporting = false, lastAt = Date.now();
  // Progression signalée par les envois eux-mêmes (toutes les 3 s au plus) ; une erreur ou une annulation arrête tout
  const worker = async () => {
    while (next < total && !stop) {
      await jobs[next++](); n++;
      if (!reporting && Date.now() - lastAt > 3000) {
        reporting = true; lastAt = Date.now();
        try { await progress(58 + Math.round((n / total) * 17), 'Écriture de l’index (' + n + '/' + total + (skipped ? ', ' + skipped + ' inchangés' : '') + ')', { n: written, b: wb }); }
        catch (e) { stop = true; throw e; } finally { reporting = false; }
      }
    }
  };
  const results = await Promise.allSettled([...Array(Math.min(PAR, total || 1))].map(worker));
  const failed = results.find((x) => x.status === 'rejected');
  if (failed) throw failed.reason;
  // ---------- Moteur rapide (format 10) : horaire compact d'un jour, chargé en mémoire par le téléphone ----------
  // Pour chaque jour (aujourd'hui − 1 → + 7) : courses groupées par parcours identique (« routes » RAPTOR), heures en tableaux d'entiers,
  // lignes passant par chaque arrêt et correspondances à pied (≤ 400 m). Un seul fichier par jour → calcul en mémoire, en millisecondes.
  const oldObj = await B.get(`idx/${f.id}/meta.json`).catch(() => null), oldMeta = oldObj ? await oldObj.json().catch(() => null) : null;
  const RT = {}, RTB = {}, PACKS = {}; let rtEnd = 0, RTBASE = null; // taille compressée de chaque fichier du moteur
  if (typeof process !== 'undefined' && process.versions?.node && nT) {
    await progress(76, 'Moteur rapide : préparation', null, { phase: 'moteur' });
    const nS = stops.length;
    // parcours (suite d'arrêts) de chaque course
    const patOf = new Int32Array(nT), patKey = new Map(), patStops = [];
    for (let t = 0; t < nT; t++) { const a = []; for (let k = start[t]; k < start[t + 1]; k++) a.push(cS[ord[k]]);
      const key = a.join(','); let id = patKey.get(key); if (id == null) { id = patStops.length; patKey.set(key, id); patStops.push(a); } patOf[t] = id; }
    // correspondances à pied entre arrêts proches (grille de ~400 m)
    const G = 0.004, cell = new Map(), gk = (la, lo) => Math.floor(la / G) + ':' + Math.floor(lo / G);
    stops.forEach((x, i) => { const k = gk(x[2], x[3]); (cell.get(k) || cell.set(k, []).get(k)).push(i); });
    const trTo = [], trSec = [], trOff = new Int32Array(nS + 1);
    for (let i = 0; i < nS; i++) { const x = stops[i], cy = Math.floor(x[2] / G), cx = Math.floor(x[3] / G), kx = Math.cos(x[2] * Math.PI / 180);
      for (let dy = -1; dy <= 1; dy++) for (let dx = -1; dx <= 1; dx++) for (const j of cell.get((cy + dy) + ':' + (cx + dx)) || []) { if (j === i) continue;
        const y = stops[j], d = Math.hypot((y[3] - x[3]) * kx, y[2] - x[2]) * 111320; if (d > 400) continue;
        let sec = Math.round(60 + d * 1.3 / 1.25); const a = stops[i][0], b = stops[j][0], pa = parOf[i], pb = parOf[j];
        const off = chgPair.get(a + '|' + b) || (pa && pb && chgPair.get(pa + '|' + pb)) || (pa && pa === pb && chgAt.get(pa)) || 0; if (off > sec) sec = off; // temps officiel (CFF)
        trTo.push(j); trSec.push(sec); }
      trOff[i + 1] = trTo.length; }
    const unb = (b) => { const bin = atob(b), u = new Uint8Array(bin.length); for (let i = 0; i < bin.length; i++) u[i] = bin.charCodeAt(i); return u; };
    const bitsOf = (ymd) => { const v = months[String(ymd).slice(0, 6)]?.[String(ymd).slice(6)]; return v ? unb(v) : null; };
    const isOn = (b, si) => !!b && !!(b[si >> 3] & (1 << (si & 7)));
    const addD = (ymd, n) => { const d = new Date(Date.UTC(Math.floor(ymd / 10000), Math.floor(ymd / 100) % 100 - 1, ymd % 100) + n * 864e5); return ymdNum(d); };
    const t0d = ymdNum(new Date());
    const XS2 = (() => { const nm = [], nIdx = new Map(), o = { id: [], n: [], la: [], lo: [], p: [], kx: {}, names: nm };
      stops.forEach((s, i) => { let ni = nIdx.get(s[1]); if (ni == null) { ni = nm.length; nm.push(s[1]); nIdx.set(s[1], ni); }
        const la = Math.round(s[2] * 1e5) / 1e5, lo = Math.round(s[3] * 1e5) / 1e5, k = tileKeys[stopTile[i]];
        o.id.push(s[0]); o.n.push(ni); o.la.push(la); o.lo.push(lo); o.p.push(s[4] || ''); if (tileKey(la, lo, GRID) !== k) o.kx[i] = k; });
      o.g = GRID; return o; })();
    // affichage des arrêts limité à ceux d'une région (les autres restent vides : même numérotation partout)
    const subXS = (inSub) => { const nm = [], nI = new Map(), o = { id: [], n: [], la: [], lo: [], p: [], kx: {}, names: nm, g: XS2.g };
      for (let i = 0; i < XS2.id.length; i++) { if (!inSub[i]) { o.id.push(''); o.n.push(0); o.la.push(0); o.lo.push(0); o.p.push(''); continue; }
        const t = XS2.names[XS2.n[i]]; let k = nI.get(t); if (k == null) { k = nm.length; nm.push(t); nI.set(t, k); }
        o.id.push(XS2.id[i]); o.n.push(k); o.la.push(XS2.la[i]); o.lo.push(XS2.lo[i]); o.p.push(XS2.p[i]); if (XS2.kx[i]) o.kx[i] = XS2.kx[i]; }
      if (!nm.length) nm.push(''); return o; };
    const XC = {}; stops.forEach((s, i) => { const t = chgAt.get(s[0]) || (parOf[i] && chgAt.get(parOf[i])) || 0; if (t) XC[i] = t; }); // temps de changement officiel à chaque arrêt
    const XS = stops.map((s, i) => { const r = [...s, tileKeys[stopTile[i]]]; r[2] = Math.round(r[2] * 1e5) / 1e5; r[3] = Math.round(r[3] * 1e5) / 1e5; return r; }); // positions à ~1 m près (fichier plus léger) // arrêts (nom, position, quai, dalle) pour le fichier du moteur
    const lastDay = Object.keys(months).sort().map((m) => Object.keys(months[m]).sort().map((d) => +(m + d))).flat().pop() || t0d;
    const toEnd = Math.max(1, Math.round((Date.UTC(+String(lastDay).slice(0, 4), +String(lastDay).slice(4, 6) - 1, +String(lastDay).slice(6)) - Date.UTC(+String(t0d).slice(0, 4), +String(t0d).slice(4, 6) - 1, +String(t0d).slice(6))) / 864e5));
    // validité du moteur (Sources → Installées) : 1, 3, 6 mois, ou 0 = tout le calendrier du GTFS
    const RTD = +f.rtDays === 0 ? Math.min(400, toEnd) : Math.max(1, Math.min(400, Math.min(+f.rtDays || 7, toEnd + 1)));
    // Fichier par bloc de P jours (Réglages : fréquence de téléchargement du moteur) : chaque course n'y est qu'une fois,
    // avec pour chaque jour la liste des courses qui roulent → le téléphone ne retélécharge qu'une fois par bloc.
    const PB = Math.max(2, Math.min(402, +f.rtBlock || 2)); /* durée par fichier (Sources : 1 jour à 6 mois) : seulement les courses du jour (+ celles de la veille après minuit) et les arrêts/lignes qu'elles desservent */
    const dayList = [];
    for (let dd = -1; dd <= RTD; dd++) {
      const ymd = addD(t0d, dd), bt = bitsOf(ymd), bp = bitsOf(addD(ymd, -1)), bn = bitsOf(addD(ymd, 1)); if (!bt && !bp) continue;
      const L = []; // courses du jour (+ celles de la veille qui roulent après minuit, heures décalées de −24 h)
      for (let t = 0; t < nT; t++) { if (start[t + 1] - start[t] < 2) continue; const sv = trips[t][2];
        if (isOn(bt, sv)) L.push(t * 4); if (isOn(bp, sv) && cA[ord[start[t + 1] - 1]] >= 86400) L.push(t * 4 + 1); if (bn && isOn(bn, sv) && cD[ord[start[t]]] < 4 * 3600) L.push(t * 4 + 2); } /* + courses du lendemain avant 4 h (heures +24 h) : correspondances après minuit dans le même calcul */ // les deux : la course d'aujourd'hui ET celle d'hier qui roule encore après minuit (bus de nuit tous les jours)
      dayList.push([ymd, L]); }
    rtEnd = dayList.length ? dayList[dayList.length - 1][0] : 0;
    /* v5 : arrêts, lignes, directions et temps de changement dans UN fichier commun (téléchargé une fois), les fichiers de jours ne gardent que les courses */
    let BH = null, baseRaw = null;
    { const b64B = (ta) => { const u = new Uint8Array(ta.buffer, ta.byteOffset, ta.byteLength); if (typeof Buffer !== 'undefined') return Buffer.from(u).toString('base64'); let t = ''; for (let i = 0; i < u.length; i += 32768) t += String.fromCharCode.apply(null, u.subarray(i, i + 32768)); return btoa(t); };
      const sH32B = (s) => { let h = 2166136261; s = String(s); for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619); return h >>> 0; }, sBaseB = (id) => { id = String(id || ''); const m = /^(\d{7})/.exec(id); if (m) return m[1]; const s = /^(ch:1:sloid:\d+)/.exec(id); return s ? s[1] : id; };
      const all1 = new Uint8Array(nS).fill(1), XSb = subXS(all1); XSb.ih = b64B(Uint32Array.from(XSb.id.map((id) => (id ? sH32B(sBaseB(id)) : 0)))); delete XSb.id;
      const raw = new TextEncoder().encode(JSON.stringify({ v: 5, base: 1, s: XSb, r: routes, h: heads, c: XC })), d = await sha7(raw);
      BH = [...d.slice(0, 8)].map((x) => x.toString(16).padStart(2, '0')).join(''); baseRaw = raw; }
    /* FICHIER UNIQUE (6 mois) : base (arrêts, lignes) + courses de TOUTES les semaines (stockées une fois) + un petit morceau par semaine
       (courses propres à la semaine + liste des courses du jour). Chaque morceau est compressé seul (Brotli 11) : le téléphone lit
       seulement base + courses communes + sa semaine, par plages (HTTP Range) dans ce fichier. */
    const encSet = async (uni, blk) => { let IDX = null; const byPat = new Map();
      for (const x of uni) { const t = x >> 2, k3 = x & 3, sh = k3 === 1 ? 86400 : k3 === 2 ? -86400 : 0, p = patOf[t]; (byPat.get(p) || byPat.set(p, []).get(p)).push([t, sh]); }
      const pats = [...byPat.keys()]; const R = pats.length; const inSub = new Uint8Array(nS); for (const p of pats) for (const s of patStops[p]) inSub[s] = 1;
      const rSO = new Int32Array(R + 1), rTO = new Int32Array(R + 1), rHO = new Int32Array(R + 1);
      let nRS = 0, nTr = 0, nTm = 0;
      for (let r = 0; r < R; r++) { const n = patStops[pats[r]].length, m = byPat.get(pats[r]).length; nRS += n; nTr += m; nTm += n * m * 2; rSO[r + 1] = nRS; rTO[r + 1] = nTr; rHO[r + 1] = nTm; }
      const rStops = new Int32Array(nRS), tTi = new Int32Array(nTr), tSh = new Int32Array(nTr), tm = new Int32Array(nTm);
      const srCnt = new Int32Array(nS + 1);
      for (let r = 0; r < R; r++) { const st = patStops[pats[r]], list = byPat.get(pats[r]);
        st.forEach((x, i) => { rStops[rSO[r] + i] = x; srCnt[x + 1]++; });
        list.sort((a, b) => (cD[ord[start[a[0]]]] - a[1]) - (cD[ord[start[b[0]]]] - b[1]));
        const n = st.length; list.forEach(([t, sh], j) => { tTi[rTO[r] + j] = t; tSh[rTO[r] + j] = sh;
          for (let i = 0; i < n; i++) { const q = ord[start[t] + i], o = rHO[r] + (j * n + i) * 2; tm[o] = cA[q] - sh; tm[o + 1] = cD[q] - sh; } }); }
      for (let i = 0; i < nS; i++) srCnt[i + 1] += srCnt[i];
      const srR = new Int32Array(nRS), srP = new Int32Array(nRS), fillS = srCnt.slice(0, nS);
      for (let r = 0; r < R; r++) for (let i = rSO[r]; i < rSO[r + 1]; i++) { const x = rStops[i], o = fillS[x]++; srR[o] = r; srP[o] = i - rSO[r]; }
      // Encodage compact (v2) : entiers variables + différences (heures d'une course par rapport à la précédente du même parcours → surtout des 0)
      // Les tableaux déductibles (rSO, rTO, rHO, srO/srR/srP) sont recalculés dans le téléphone.
      let vb = new Uint8Array(1 << 20), vn = 0;
      const put = (x) => { if (vn + 5 > vb.length) { const nb = new Uint8Array(vb.length * 2); nb.set(vb); vb = nb; } x >>>= 0; while (x > 127) { vb[vn++] = (x & 127) | 128; x >>>= 7; } vb[vn++] = x; };
      const zz = (x) => put((x << 1) ^ (x >> 31));
      put(5); put(nS); /* v376 format 5 */ put(R); put(nTr); put(trTo.length);
      for (let r = 0; r < R; r++) { put(rSO[r + 1] - rSO[r]); put(rTO[r + 1] - rTO[r]); }
      { let p = 0; for (let i = 0; i < nRS; i++) { zz(rStops[i] - p); p = rStops[i]; } }
      { let p = 0; for (let i = 0; i < nTr; i++) { zz(tTi[i] - p); p = tTi[i]; } }
      for (let i = 0; i < nTr; i += 4) { let b = 0; for (let j = 0; j < 4 && i + j < nTr; j++) b |= (tSh[i+j] === 86400 ? 1 : tSh[i+j] === -86400 ? 2 : 0) << (j*2); if (vn+1 > vb.length) { const nb=new Uint8Array(vb.length*2); nb.set(vb); vb=nb; } vb[vn++] = b; } /* v376 : décalage jour sur 2 bits/course au lieu d'1 octet */
      for (let r = 0; r < R; r++) { const n2 = (rSO[r + 1] - rSO[r]) * 2, m = rTO[r + 1] - rTO[r], ho = rHO[r];
        for (let j = 0; j < m; j++) { const o = ho + j * n2;
          if (j === 0) for (let i = 0; i < n2; i++) zz(tm[o + i] - (i ? tm[o + i - 1] : 0));
          else for (let i = 0; i < n2; i++) zz((tm[o + i] - tm[o + i - n2]) - (i ? tm[o + i - 1] - tm[o + i - 1 - n2] : 0)); } }
      for (let i = 0; i < nS; i++) put(inSub[i] ? trOff[i + 1] - trOff[i] : 0);
      for (let i = 0; i < nS; i++) if (inSub[i]) for (let o = trOff[i]; o < trOff[i + 1]; o++) { zz(trTo[o] - i); put(trSec[o]); }
      { // v4 : jours du fichier + courses actives (indices, en différences)
        const idxOf = IDX = new Map(); for (let i = 0; i < nTr; i++) idxOf.set(tTi[i] * 4 + (tSh[i] === 86400 ? 1 : tSh[i] === -86400 ? 2 : 0), i);
        put(blk.length);
        for (const [y, L] of blk) { put(y); const a = L.map((x) => idxOf.get(x)).filter((v) => v != null).sort((p, q) => p - q); put(a.length); let p = 0; for (const v of a) { put(v - p); p = v; } } }
      { // v4 : tout l'affichage dans le même fichier (arrêts, lignes, directions, courses) → le téléphone n'a besoin d'aucun autre fichier d'horaire
        const xr = {}, xh = {}, xt = new Array(nTr);
        for (let i = 0; i < nTr; i++) { const tr = trips[tTi[i]]; xt[i] = [tr[0], tr[1], tr[3], tr[4] >= 0 && shapes[tr[4]] ? tr[4] : -1]; xr[tr[1]] ||= routes[tr[1]]; if (!(tr[3] in xh)) xh[tr[3]] = heads[tr[3]]; } // (R est ici le nombre de parcours, pas la fonction)
        // format compact (v2) : colonnes, noms d'arrêts sans doublons, identifiants de courses avec préfixe commun, dalle recalculée dans le téléphone
        const tHash = (s) => { let h1 = 0xdeadbeef, h2 = 0x41c6ce57; for (let i = 0; i < s.length; i++) { const c = s.charCodeAt(i); h1 = Math.imul(h1 ^ c, 2654435761); h2 = Math.imul(h2 ^ c, 1597334677); } h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909); h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909); return 4294967296 * (2097151 & h2) + (h1 >>> 0); }; /* identifiant de course → numéro (53 bits), le temps réel compare les numéros */
        /* colonnes binaires (base64) : numéros de course (40 bits), ligne, direction, tracé (absent s'il n'y en a aucun) ; arrêts : numéro de l'identifiant (32 bits) */
        const b64 = (ta) => { const u = new Uint8Array(ta.buffer, ta.byteOffset, ta.byteLength); if (typeof Buffer !== 'undefined') return Buffer.from(u).toString('base64'); let t = ''; for (let i = 0; i < u.length; i += 32768) t += String.fromCharCode.apply(null, u.subarray(i, i + 32768)); return btoa(t); }; /* Node (GitHub) ou navigateur */
        const col = (a) => { const mx = a.reduce((m, v) => Math.max(m, v), 0), T = mx < 65536 ? Uint16Array : Uint32Array; return { w: T.BYTES_PER_ELEMENT, b: b64(T.from(a)) }; };
        const nH = xt.map((x) => tHash(String(x[0]))), nlo = new Uint32Array(nH.length), nhi = new Uint8Array(nH.length); nH.forEach((v, i) => { const w = v % 1099511627776; nlo[i] = w % 4294967296; nhi[i] = Math.floor(w / 4294967296); });
        const shA = xt.map((x) => x[3]), anySh = shA.some((v) => v >= 0);
        const sH32 = (s) => { let h = 2166136261; s = String(s); for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619); return h >>> 0; }, sBase = (id) => { id = String(id || ''); const m = /^(\d{7})/.exec(id); if (m) return m[1]; const s = /^(ch:1:sloid:\d+)/.exec(id); return s ? s[1] : id; };
        const xc = { v: 5, b: BH, t: { nlo: b64(nlo), nhi: b64(nhi), r: col(xt.map((x) => x[1])), h: col(xt.map((x) => x[2])), ...(anySh ? { sh: col(shA.map((v) => v + 1)) } : {}) } }; /* arrêts et lignes : fichier commun BH */
        const xb = new TextEncoder().encode(JSON.stringify(xc));
        put(xb.length); if (vn + xb.length > vb.length) { const nb = new Uint8Array(vn + xb.length + 16); nb.set(vb.subarray(0, vn)); vb = nb; } vb.set(xb, vn); vn += xb.length; }
      return { raw: vb.slice(0, vn), idxOf: IDX }; };
    /* v375 : découpage régional du moteur. Chaque région (case de 1°) publie son propre pack
       (base réduite + courses communes + calendrier + semaines), chaque morceau compressé seul
       en Brotli 11 sous Node/GitHub (packEngine). Le téléphone ne télécharge que les régions du trajet. */
    const buildPack = async (dl, bRaw, onSub) => {
      const WK = PB, weeks = []; for (let i = 0; i < dl.length; i += WK) weeks.push(dl.slice(i, i + WK));
      const wc = new Map(); for (const w of weeks) { const st = new Set(); for (const [, L] of w) for (const x of L) st.add(x); for (const x of st) wc.set(x, (wc.get(x) || 0) + 1); }
      const Gset = new Set(), gMin = Math.max(1, Math.ceil(weeks.length * 0.5)); for (const [x, c] of wc) if (c >= gMin) Gset.add(x); /* « communes » : courses présentes dans au moins 50 % des périodes ; leurs jours sont donnés par un calendrier (service × décalage), plus par des listes dans les périodes */
      const gE = await encSet(Gset, []), raws = [bRaw, gE.raw];
      /* calendrier des courses communes : chaque course → couple (service, décalage veille/jour/lendemain) ; un bit par jour pour chaque couple */
      const nGt = gE.idxOf.size, gi2p = new Uint32Array(nGt), pairIx = new Map(); let nP = 0;
      for (const [x, i] of gE.idxOf) { const key = trips[x >> 2][2] * 4 + (x & 3); let pI = pairIx.get(key); if (pI == null) { pI = nP++; pairIx.set(key, pI); } gi2p[i] = pI; }
      const nD = dl.length, bpp = (nD + 7) >> 3, cal = new Uint8Array(nP * bpp);
      dl.forEach(([, L], di) => { for (const x of L) { const i = gE.idxOf.get(x); if (i == null) continue; const pI = gi2p[i]; cal[pI * bpp + (di >> 3)] |= 1 << (di & 7); } });
      const b64c = (ta) => { const u = new Uint8Array(ta.buffer, ta.byteOffset, ta.byteLength); if (typeof Buffer !== 'undefined') return Buffer.from(u).toString('base64'); let t = ''; for (let i = 0; i < u.length; i += 32768) t += String.fromCharCode.apply(null, u.subarray(i, i + 32768)); return btoa(t); };
      const calRaw = new TextEncoder().encode(JSON.stringify({ d0: dl[0][0], nd: nD, np: nP, w: nP < 65536 ? 2 : 4, p: b64c(nP < 65536 ? Uint16Array.from(gi2p) : gi2p), c: b64c(cal) }));
      /* v381 : morceaux de semaine encodés en parallèle (4), ordre gardé */
      let wkDone = 0;
      const weekRaws = await pool7(weeks, 4, async (w) => { const own = new Set(); for (const [, L] of w) for (const x of L) if (!Gset.has(x)) own.add(x);
        const oE = await encSet(own, w.map(([y, L]) => [y, L.filter((x) => !Gset.has(x))])), hv = [], pv = (x) => { x >>>= 0; while (x > 127) { hv.push((x & 127) | 128); x >>>= 7; } hv.push(x); };
        pv(0); /* plus de listes des courses communes : le calendrier (morceau « c ») les donne */
        const wr = new Uint8Array(hv.length + oE.raw.length); wr.set(hv); wr.set(oE.raw, hv.length); if (onSub) onSub('semaines ' + (++wkDone) + '/' + weeks.length); return wr; });
      raws.push(...weekRaws);
      raws.push(calRaw); /* dernier morceau : calendrier des courses communes */
      /* v381 : tous les morceaux compressés en parallèle (Brotli 11, semaphore global) */
      let brDone = 0;
      const pks = await pool7(raws, 8, async (r) => { const pk = await packEngine(r); if (onSub) onSub('Brotli 11 ' + (++brDone) + '/' + raws.length + ' morceaux'); return pk; });
      let enc = pks.length ? pks[pks.length - 1].enc : 'br'; const cz = pks.map((pk) => pk.b);
      const tot = cz.reduce((a, c) => a + c.length, 0), file = new Uint8Array(tot), offs = []; { let o = 0; for (const c of cz) { file.set(c, o); offs.push([o, c.length]); o += c.length; } }
      const dF = await sha7(file), HF = [...dF.slice(0, 8)].map((x) => x.toString(16).padStart(2, '0')).join(''), keyF = `idx/${f.id}/o/${HF}.json`; used.add(keyF);
      if (!have.has(keyF)) { RTB[HF] = file.length; have.add(keyF); wb += file.length; written++; await B.put(keyF, file, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'public, max-age=31536000, immutable' } }); }
      /* Fichier combiné par période : base + courses communes + calendrier + période, concaténés tels quels
         (chaque morceau reste compressé séparément). Le téléphone le télécharge en UNE demande directe sur R2
         au lieu de 4 lectures par plages ; le fichier unique reste là en secours (anciennes versions, étalement). */
      const ONE = []; /* v377 : plus de fichier combiné par semaine (commun dupliqué), lecture par plages du fichier unique */
    PACKS[HF] = { enc, b: offs[0], g: offs[1], c: offs[offs.length - 1], w: offs.slice(2, offs.length - 1), nG: Gset.size };
  return { HF, weeks };
    };
    const zoneOfStop = stops.map((x) => Math.floor(x[2]) + '_' + Math.floor(x[3]));
    const patZones = patStops.map((st) => [...new Set(st.map((i) => zoneOfStop[i]))]);
    const zoneSet = new Set(); for (const zs of patZones) for (const z of zs) zoneSet.add(z);
    if (zoneSet.size <= 2) { /* petit réseau : un seul pack, format inchangé */
      const { HF, weeks } = await buildPack(dayList, baseRaw, (sub) => progress(85, 'Moteur — ' + sub, null, { phase: 'moteur', sub }).catch(() => {}));
      await progress(97, 'Moteur terminé', null, { phase: 'moteur' });
      weeks.forEach((w, k) => { for (const [y] of w) RT[y] = HF + '@' + k; });
    } else {
      await progress(78, 'Moteur rapide : ' + zoneSet.size + ' régions', null, { phase: 'moteur', sub: 'régions 0/' + zoneSet.size });
      /* v381 : régions en parallèle, 2 à la fois (prudence mémoire ; le Brotli
         global reste borné à 8). RT/PACKS/used/have : clés distinctes par région. */
      let regDone = 0; const regTotal = zoneSet.size;
      await pool7([...zoneSet].sort(), 2, async (z) => {
        const dl = dayList.map(([y, L]) => [y, L.filter((x) => patZones[patOf[x >> 2]].includes(z))]);
        if (!dl.some(([, L]) => L.length)) return; /* v381 : fonction de région */
        const inSub = new Uint8Array(nS), seenPat = new Set();
        for (const [, L] of dl) for (const x of L) { const pi = patOf[x >> 2]; if (!seenPat.has(pi)) { seenPat.add(pi); for (const i of patStops[pi]) inSub[i] = 1; } }
        const b64Z = (ta) => { const u = new Uint8Array(ta.buffer, ta.byteOffset, ta.byteLength); if (typeof Buffer !== 'undefined') return Buffer.from(u).toString('base64'); let t = ''; for (let i = 0; i < u.length; i += 32768) t += String.fromCharCode.apply(null, u.subarray(i, i + 32768)); return btoa(t); };
        const sH32Z = (t) => { let h = 2166136261; t = String(t); for (let i = 0; i < t.length; i++) h = Math.imul(h ^ t.charCodeAt(i), 16777619); return h >>> 0; }, sBaseZ = (id) => { id = String(id || ''); const m = /^(\d{7})/.exec(id); if (m) return m[1]; const q = /^(ch:1:sloid:\d+)/.exec(id); return q ? q[1] : id; };
        const XSz = subXS(inSub); XSz.ih = b64Z(Uint32Array.from(XSz.id.map((id) => (id ? sH32Z(sBaseZ(id)) : 0)))); delete XSz.id;
        const bRaw = new TextEncoder().encode(JSON.stringify({ v: 5, base: 1, s: XSz, r: routes, h: heads, c: XC }));
        const { HF, weeks } = await buildPack(dl, bRaw, (sub) => progress(78 + Math.round((regDone / regTotal) * 19), 'Moteur région ' + z + ' — ' + sub, null, { phase: 'moteur', sub: 'régions ' + regDone + '/' + regTotal }).catch(() => {}));
        weeks.forEach((w, k) => { for (const [y] of w) (RT[y] ||= {})[z] = HF + '@' + k; });
        regDone++; await progress(78 + Math.round((regDone / regTotal) * 19), 'Moteur : régions ' + regDone + '/' + regTotal, null, { phase: 'moteur', sub: 'régions ' + regDone + '/' + regTotal }).catch(() => {});
      });
    }
  }
  // Déploiement étalé (Réglages : sur 1 à 7 jours) : l'ancien fichier du moteur reste valable pour les jours qu'il couvre ;
  // chaque téléphone passe au nouveau à une heure tirée au hasard dans la période (même après un horaire modifié : le fichier est autonome).
  // historique des versions publiées du moteur (page Déploiement)
  let rtHist = (oldMeta && oldMeta.rtHist) || [];
  const HS = (v) => (v == null ? [] : typeof v === 'string' ? [v] : Object.values(v)), J = (v) => JSON.stringify(v ?? null); // un jour : un fichier, ou un par région
  const allH = [...new Set(Object.values(RT).flatMap(HS))];
  { const changed = !oldMeta || !oldMeta.rt || Object.keys(RT).some((y) => J(oldMeta.rt[y]) !== J(RT[y]));
    if (changed && allH.length) { const old = (oldMeta && oldMeta.rtHist) || []; rtHist = [...rtHist, { at: Date.now(), how: f.how || 'auto', h: allH[0], b: allH.reduce((s, h) => s + (RTB[String(h).split('@')[0]] || 0), 0) || old.at(-1)?.b }].slice(-30); } }
  const RTS = Math.max(1, Math.min(14, +f.rtSpread || 1)), rtPrev = {}; let rtAt = Date.now();
  if (oldMeta && oldMeta.fmt >= 12 && oldMeta.rt) {
    let same = true; for (const y of Object.keys(RT)) if (J(oldMeta.rt[y]) !== J(RT[y])) { same = false; break; }
    if (same && oldMeta.rtAt) rtAt = oldMeta.rtAt;
    const keep = (y, oh) => { // ancien fichier (ou anciens fichiers par région) gardé pendant l'étalement
      const nv = RT[y]; if (!nv || !oh) return;
      if (typeof nv === 'object' && typeof oh === 'string') return; /* v375 : passage au régional, pas d'étalement depuis l'ancien pack entier */
      if (typeof nv === 'string' && typeof oh === 'string' && oh.includes('@')) { const hf = oh.split('@')[0], ok = `idx/${f.id}/o/${hf}.json`; if (oh !== nv && have.has(ok)) { rtPrev[y] = oh; used.add(ok); if (oldMeta.rtPacks && oldMeta.rtPacks[hf]) PACKS[hf] = oldMeta.rtPacks[hf]; } return; } /* fichier unique précédent gardé pour l'étalement */
      if (typeof nv === 'string' && typeof oh === 'string') { const ok = `idx/${f.id}/o/${oh}.json`; if (oh !== nv && have.has(ok)) { rtPrev[y] = oh; used.add(ok); } return; }
      if (typeof nv === 'object' && typeof oh === 'object') { const p = {}; for (const [z, h] of Object.entries(oh)) { const ok = `idx/${f.id}/o/${String(h).split('@')[0]}.json`; if (nv[z] && nv[z] !== h && have.has(ok)) { p[z] = h; used.add(ok); if (oldMeta.rtPacks && oldMeta.rtPacks[String(h).split('@')[0]]) PACKS[String(h).split('@')[0]] = oldMeta.rtPacks[String(h).split('@')[0]]; } } if (Object.keys(p).length) rtPrev[y] = p; } /* v375 : ancien pack régional gardé pendant l'étalement */ };
    /* v377 : pas d'étalement, une seule génération moteur, anciens packs supprimés par le nettoyage ci-dessous */
    if (false && same && oldMeta.rtPrev /* v377 : une seule génération moteur par source */ && Date.now() - rtAt < RTS * 864e5) for (const [y, oh] of Object.entries(oldMeta.rtPrev)) keep(y, oh);
  }
  // Fichier d'information léger (quelques Ko) : tout le reste est lu à la demande
  let bb = null; for (const s of stops) bb = bb ? [Math.min(bb[0], s[2]), Math.min(bb[1], s[3]), Math.max(bb[2], s[2]), Math.max(bb[3], s[3])] : [s[2], s[3], s[2], s[3]];
  /* v379 : agencies toujours écrits dans le meta, nécessaires aux couleurs des lignes.
     Repli : ancien meta, puis identifiants d'exploitant des lignes, puis nom de la source.
     Un meta sans agencies casse la correspondance des couleurs sur le téléphone. */
  for (const [id, name] of Object.entries(oldMeta?.agencies || {})) if (!agencies[id]) agencies[id] = name;
  for (const r of routes) { const id = r[5] || ''; if (!agencies[id]) agencies[id] = agencies[''] || id || f.name || f.id; }
  if (!Object.keys(agencies).length) agencies[''] = f.name || f.id;
  const meta = { fmt: 15, rtz: 2, rtBase: RTBASE, rtPacks: PACKS, slim: SLIM, rtHist, rtEnd, rtv: 2, rtAt, rts: RTS, rtPrev, rtd: f.rtDays ?? 7, rtb: +f.rtBlock || 1, h: HX, rt: RT, shapes: shapes.filter(Boolean).length, grid: GRID, bs: BUCKET_SIZE, v, tz, country: f.country, name: f.name, license: f.license, attribution: f.attribution,
    agencies, tiles: Object.keys(tiles), months: Object.keys(months), trips: nT, stops: stops.length, services: S,
    bbox: bb, built: new Date().toISOString() };
  await progress(98, 'Finalisation');
  const old = oldMeta ? { json: async () => oldMeta } : null;
  await B.put(`idx/${f.id}/meta.json`, JSON.stringify(meta), { httpMetadata: { contentType: 'application/json', cacheControl: 'no-cache' } });

  // Suppression des fichiers qui n'existent plus (après le passage au nouvel index : l'app n'est jamais sans index complet)
  const gone = [...have].filter((k) => !used.has(k));
  for (let i = 0; i < gone.length; i += 1000) await B.delete(gone.slice(i, i + 1000));
  // Anciens index par dossier de version (formats précédents)
  if (old) {
    const ov = (await old.json().catch(() => ({}))).v;
    let cursor;
    if (ov) do {
      const l = await B.list({ prefix: `idx/${f.id}/${ov}/`, cursor });
      if (l.objects.length) await B.delete(l.objects.map((o) => o.key));
      cursor = l.truncated ? l.cursor : null;
    } while (cursor);
  }
  console.log(`${f.id} : ${written} fichier(s) écrit(s), ${skipped} inchangé(s), ${gone.length} supprimé(s)`);
  // Modes réellement présents (route_type) et réseaux (agences)
  const M = (t) => (t === 0 || t === 1 || (t >= 400 && t < 500) || (t >= 900 && t < 1000) ? 'tram' : t === 2 || t === 7 || t === 12 || (t >= 100 && t < 200) || t === 1400 ? 'train' : t === 4 || (t >= 1000 && t < 1300) ? 'bateau' : t === 3 || t === 11 || (t >= 200 && t < 300) || (t >= 700 && t < 900) ? 'bus' : 'autre');
  const modes = [...new Set(routes.map((r) => M(r[2])))];
  const calDays = Object.keys(months).sort().flatMap((m) => Object.keys(months[m]).sort().map((d) => +(m + d))), zipSize = (await B.head('gtfs/' + f.id + '.zip').catch(() => null))?.size || null;
  let engBytes = 0; { let cur; do { const l = await B.list({ prefix: `idx/${f.id}/o/`, cursor: cur, limit: 1000 }); for (const o of l.objects) if (used.has(o.key)) engBytes += o.size || 0; cur = l.truncated ? l.cursor : null; } while (cur); } /* taille du moteur complet (fichiers utilisés) */
  const rtDays = Object.keys(RT).map(Number).sort((a, b) => a - b);
  return { eng0: rtDays[0] || null, eng1: rtDays[rtDays.length - 1] || null, engBytes, cal0: calDays[0] || null, cal1: calDays[calDays.length - 1] || null, zipSize, shapes: shapes.filter(Boolean).length, written, unchanged: skipped, removed: gone.length, stops: stops.length, trips: trips.length, stopTimes: N, tiles: Object.keys(tiles).length, modes, agencies: Object.values(agencies).filter(Boolean).slice(0, 10) };
}

// Fichier de recherche des arrêts (lu directement par l'app) :
// un arrêt par nom (quais regroupés à moins de ~400 m), avec l'identifiant utilisé par l'API (feed|g|tuile).
export async function buildSearch(B, f) {
  const key = 'gtfs/' + f.id + '.zip';
  const ents = await zipEntries(B, key);
  if (!ents['stops.txt']) return 0;
  const groups = new Map(); let g = 0;
  await rows(await fileStream(B, key, ents['stops.txt']), (r, c) => {
    const lt = +r[c.stop_lat], ln = +r[c.stop_lon];
    if ((!lt && !ln) || (r[c.location_type] && r[c.location_type] !== '0')) return; // même filtre que l'index
    const i = g++, name = (r[c.stop_name] || '').trim(); if (!name) return;
    const list = groups.get(name) || groups.set(name, []).get(name);
    const near = list.find((x) => Math.abs(x[1] - lt) < 0.004 && Math.abs(x[2] - ln) < 0.006);
    if (near) { near[5] = (near[5] || 1) + 1; return; } // quai supplémentaire du même arrêt
    list.push([name, +lt.toFixed(5), +ln.toFixed(5), i, tileKey(lt, ln, GRID)]);
  });
  const s = [...groups.values()].flat().map((x) => x.slice(0, 5));
  const sk = 'idx/' + f.id + '/search.json', body = { f: f.id, c: f.country || '', n: f.name || '', s };
  const prev = await B.get(sk).then((o) => (o ? o.json() : null)).catch(() => null); // réécrit seulement s'il a changé
  if (!prev || JSON.stringify({ f: prev.f, c: prev.c, n: prev.n, s: prev.s }) !== JSON.stringify(body))
    await B.put(sk, JSON.stringify({ ...body, at: new Date().toISOString() }), { httpMetadata: { contentType: 'application/json' } });
  return s.length;
}

// Douglas-Peucker (coordonnées [lon, lat], tolérance en degrés)
function simplify(p, tol) {
  if (p.length < 3) return p;
  const keep = new Uint8Array(p.length); keep[0] = keep[p.length - 1] = 1;
  const st = [[0, p.length - 1]];
  while (st.length) {
    const [a, b] = st.pop(); let md = 0, mi = -1;
    const [ax, ay] = p[a], [bx, by] = p[b], dx = bx - ax, dy = by - ay, L = dx * dx + dy * dy;
    for (let i = a + 1; i < b; i++) {
      const [x, y] = p[i]; let t = L ? ((x - ax) * dx + (y - ay) * dy) / L : 0; t = t < 0 ? 0 : t > 1 ? 1 : t;
      const ex = ax + t * dx - x, ey = ay + t * dy - y, d = ex * ex + ey * ey;
      if (d > md) { md = d; mi = i; }
    }
    if (mi > 0 && md > tol * tol) { keep[mi] = 1; st.push([a, mi], [mi, b]); }
  }
  return p.filter((_, i) => keep[i]);
}
function encPoly5(coords) {
  let out = '', pl = 0, pn = 0;
  const enc = (v) => { v = v < 0 ? ~(v << 1) : v << 1; let s = ''; while (v >= 0x20) { s += String.fromCharCode((0x20 | (v & 0x1f)) + 63); v >>= 5; } return s + String.fromCharCode(v + 63); };
  for (const [lon, lat] of coords) { const a = Math.round(lat * 1e5), b = Math.round(lon * 1e5); out += enc(a - pl) + enc(b - pn); pl = a; pn = b; }
  return out;
}
