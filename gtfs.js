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
export const BUCKET_SIZE = 2048;

export async function buildIndex(B, f, progress = async () => {}) {
  const key = 'gtfs/' + f.id + '.zip';
  const ents = await zipEntries(B, key);
  const read = async (n, cb) => { if (ents[n]) await rows(await fileStream(B, key, ents[n]), cb); };

  await progress(35, 'Lecture des arrêts et lignes');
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
  await read('stops.txt', (r, c) => {
    const lt = +r[c.stop_lat], ln = +r[c.stop_lon];
    if ((!lt && !ln) || (r[c.location_type] && r[c.location_type] !== '0')) return;
    sIdx[r[c.stop_id]] = stops.length;
    stops.push([r[c.stop_id], r[c.stop_name] || '', +lt.toFixed(6), +ln.toFixed(6), r[c.platform_code] || '']);
  });

  const svcs = [], svIdx = {}, heads = [], hIdx = {}, trips = [], tIdx = {};
  const si = (s) => (svIdx[s] ??= svcs.push(s) - 1), hi = (h) => (hIdx[h] ??= heads.push(h) - 1);
  await read('trips.txt', (r, c) => {
    const ri = rIdx[r[c.route_id]]; if (ri == null) return;
    tIdx[r[c.trip_id]] = trips.length;
    trips.push([r[c.trip_id], ri, si(r[c.service_id]), hi(r[c.trip_headsign] || ''), []]);
  });

  await progress(50, 'Lecture des horaires (stop_times)');
  await read('stop_times.txt', (r, c) => {
    const t = tIdx[r[c.trip_id]], s = sIdx[r[c.stop_id]];
    if (t == null || s == null) return;
    const a = hms(r[c.arrival_time]), d = hms(r[c.departure_time]);
    trips[t][4].push([s, a < 0 ? d : a, d < 0 ? a : d, +r[c.stop_sequence]]);
  });

  // Tri, interpolation des heures manquantes, index des départs par dalle géographique
  const tiles = {};
  trips.forEach((t, ti) => {
    const st = t[4].sort((x, y) => x[3] - y[3]);
    for (let i = 0; i < st.length; i++) if (st[i][2] < 0) {
      let j = i; while (j < st.length && st[j][2] < 0) j++;
      const a = st[i - 1], b = st[j];
      for (let k = i; k < j; k++) {
        const v = a && b ? Math.round(a[2] + ((b[1] - a[2]) * (k - i + 1)) / (j - i + 1)) : (a ? a[2] : b ? b[1] : 0);
        st[k][1] = st[k][2] = v;
      }
      i = j;
    }
    for (let p = 0; p < st.length; p++) { // dernier arrêt inclus (marqué), utile pour les arrivées
      const s = stops[st[p][0]], k = tileKey(s[2], s[3], GRID), last = p === st.length - 1;
      ((tiles[k] ||= {})[st[p][0]] ||= []).push([last ? st[p][1] : st[p][2], ti, p, t[2], t[1], t[3], last ? 1 : 0]);
    }
  });

  await progress(75, 'Écriture de l’index');
  const v = Date.now().toString(36), pre = `idx/${f.id}/${v}/`;
  const jobs = [];
  for (const [k, t] of Object.entries(tiles)) jobs.push(() => { for (const arr of Object.values(t)) arr.sort((x, y) => x[0] - y[0]); return B.put(pre + 't/' + k + '.json', JSON.stringify(t)); });
  for (let b = 0; b * BUCKET_SIZE < trips.length; b++) jobs.push(() => B.put(pre + 'b/' + b + '.json', JSON.stringify(trips.slice(b * BUCKET_SIZE, (b + 1) * BUCKET_SIZE))));
  const total = jobs.length, PAR = typeof process !== 'undefined' && process.versions?.node ? 32 : 4; // 32 envois simultanés sur GitHub
  let n = 0, next = 0, stop = false, reporting = false, lastAt = Date.now();
  // Progression signalée par les envois eux-mêmes (toutes les 3 s au plus) ; une erreur ou une annulation arrête tout
  const worker = async () => {
    while (next < total && !stop) {
      await jobs[next++](); n++;
      if (!reporting && Date.now() - lastAt > 3000) {
        reporting = true; lastAt = Date.now();
        try { await progress(75 + Math.round((n / total) * 24), 'Écriture de l’index (' + n + '/' + total + ')'); }
        catch (e) { stop = true; throw e; } finally { reporting = false; }
      }
    }
  };
  const results = await Promise.allSettled([...Array(Math.min(PAR, total || 1))].map(worker));
  const failed = results.find((x) => x.status === 'rejected');
  if (failed) throw failed.reason;
  const meta = { fmt: 2, grid: GRID, v, tz, country: f.country, agencies, routes, routeIds, cal, cd, svcs, heads, stops, tiles: Object.keys(tiles), trips: trips.length,
    name: f.name, license: f.license, attribution: f.attribution, built: new Date().toISOString() };
  await progress(99, 'Finalisation');
  const old = await B.get(`idx/${f.id}/meta.json`);
  await B.put(`idx/${f.id}/meta.json`, JSON.stringify(meta));

  // Nettoyage de l'ancienne version
  if (old) {
    const ov = (await old.json()).v;
    let cursor;
    do {
      const l = await B.list({ prefix: `idx/${f.id}/${ov}/`, cursor });
      if (l.objects.length) await B.delete(l.objects.map((o) => o.key));
      cursor = l.truncated ? l.cursor : null;
    } while (cursor);
  }
  // Modes réellement présents (route_type) et réseaux (agences)
  const M = (t) => (t === 0 || t === 1 || (t >= 400 && t < 500) || (t >= 900 && t < 1000) ? 'tram' : t === 2 || t === 7 || t === 12 || (t >= 100 && t < 200) || t === 1400 ? 'train' : t === 4 || (t >= 1000 && t < 1300) ? 'bateau' : t === 3 || t === 11 || (t >= 200 && t < 300) || (t >= 700 && t < 900) ? 'bus' : 'autre');
  const modes = [...new Set(routes.map((r) => M(r[2])))];
  return { stops: stops.length, trips: trips.length, tiles: Object.keys(tiles).length, modes, agencies: Object.values(agencies).filter(Boolean).slice(0, 10) };
}
