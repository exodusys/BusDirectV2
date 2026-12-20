// Tracés pfaedle : accroche chaque course GTFS au réseau OpenStreetMap (route et rail),
// produit shapes.txt, compressé en Brotli niveau 11, rangé dans R2 geo/<CC>/pfaedle/<source>/shapes.txt.br
// trips.txt (avec le shape_id de chaque course) est rangé à côté, sinon shapes.txt est inutilisable.
// pfaedle : GPL-3.0, exécuté comme outil séparé (Docker) ; tracés © contributeurs OpenStreetMap (ODbL)
// Usage Docker officiel (README ad-freiburg/pfaedle) : monter /osm, /gtfs et /gtfs-out,
// lancer avec « -x /osm/<carte> -i /gtfs/<feed>.zip » ; la sortie va dans /gtfs-out (pas d'option -o).
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync, rmSync, createReadStream } from 'node:fs';
import { createInterface } from 'node:readline';
import { brotliCompress, constants as ZC } from 'node:zlib';
import { withAuth } from '../auth.js';
const br11 = (b) => new Promise((res, rej) => brotliCompress(b, { params: { [ZC.BROTLI_PARAM_QUALITY]: 11, [ZC.BROTLI_PARAM_LGWIN]: 24, [ZC.BROTLI_PARAM_SIZE_HINT]: b.length } }, (e, x) => (e ? rej(e) : res(x))));
const run = (cmd, args) => new Promise((res) => { const ch = spawn(cmd, args, { stdio: 'inherit' }); ch.on('exit', (c) => res(c === 0)); ch.on('error', () => res(false)); });

// Compactage avant stockage : simplification ~1 m, coordonnées 5 décimales (~1 m),
// tracés identiques dédupliqués (un seul shape_id gardé, trips.txt remappé),
// trips.txt réduit à trip_id,shape_id. Sans ça, shapes.txt suisse = 66 Mo en Brotli.
const h32 = (s) => { let h = 2166136261; s = String(s); for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619); return h >>> 0; };
const stopBase = (id) => { id = String(id || ''); const m = /^(\d{7})/.exec(id); if (m) return m[1]; const x = /^(ch:1:sloid:\d+)/.exec(id); return x ? x[1] : id; };
// Lecture CSV GTFS : les champs entre guillemets peuvent contenir des virgules
// (ex. trip_headsign « Thônex, Moillesulaz ») — un split(',') décalait shape_id
// et faisait perdre la correspondance de presque toutes ces courses (2026-12-20).
const csv = (line) => { if (!line.includes('"')) return line.split(',');
  const out = []; let cur = '', q = false;
  for (let i = 0; i < line.length; i++) { const ch = line[i];
    if (q) { if (ch === '"') { if (line[i + 1] === '"') { cur += '"'; i++; } else q = false; } else cur += ch; }
    else if (ch === '"') q = true;
    else if (ch === ',') { out.push(cur); cur = ''; }
    else cur += ch; }
  out.push(cur); return out; };
async function compact(shapesPath, tripsPath, stopTimesPath) {
  // Lecture en flux : shapes.txt suisse dépasse 512 Mo, impossible en une seule chaîne
  const byId = new Map(); let a, b, d, e, first = true;
  for await (const line of createInterface({ input: createReadStream(shapesPath) })) {
    if (first) { const sh = csv(line); a = sh.indexOf('shape_id'); b = sh.indexOf('shape_pt_lat'); d = sh.indexOf('shape_pt_lon'); e = sh.indexOf('shape_pt_sequence'); first = false; continue; }
    const c = csv(line); if (!c[a]) continue;
    let arr = byId.get(c[a]); if (!arr) byId.set(c[a], arr = []); arr.push([+c[e] || 0, +c[d], +c[b]]); }
  const simp = (pts) => { if (pts.length < 3) return pts; const keep = new Uint8Array(pts.length); keep[0] = keep[pts.length - 1] = 1;
    const stack = [[0, pts.length - 1]], EPS = 0.00001;
    while (stack.length) { const [i0, i1] = stack.pop(), [x0, y0] = pts[i0], [x1, y1] = pts[i1];
      const dx = x1 - x0, dy = y1 - y0, L = Math.hypot(dx, dy) || 1e-12; let bi = -1, bd = EPS;
      for (let i = i0 + 1; i < i1; i++) { const dist = Math.abs((pts[i][0] - x0) * dy - (pts[i][1] - y0) * dx) / L; if (dist > bd) { bd = dist; bi = i; } }
      if (bi > 0) { keep[bi] = 1; stack.push([i0, bi], [bi, i1]); } }
    return pts.filter((_, i) => keep[i]); };
  const seen = new Map(), remap = new Map(), perShape = [];
  let n = 0;
  for (const [id, rows] of byId) { rows.sort((x, y) => x[0] - y[0]);
    const pts = simp(rows.map((r) => [r[1], r[2]])).map(([lo, la]) => [lo.toFixed(5), la.toFixed(5)]);
    const key = pts.map((q) => q.join(',')).join(';');
    if (seen.has(key)) { remap.set(id, seen.get(key)); continue; }
    const nid = String(++n); seen.set(key, nid); remap.set(id, nid);
    perShape.push([nid, pts.map(([lo, la], i) => `${nid},${la},${lo},${i + 1}`).join('\n') + '\n', pts[0]]); }
  // Clé par suite d'arrêts : l'identifiant de course du moteur du téléphone ne correspond pas
  // toujours à celui du GTFS pfaedle (versions différentes), la suite d'arrêts, elle, correspond.
  const seqOf = new Map();
  if (stopTimesPath && existsSync(stopTimesPath)) { let ti2, si2, qi, f3 = true; const byTrip = new Map();
    for await (const line of createInterface({ input: createReadStream(stopTimesPath) })) {
      if (f3) { const th = csv(line); ti2 = th.indexOf('trip_id'); si2 = th.indexOf('stop_id'); qi = th.indexOf('stop_sequence'); f3 = false; continue; }
      const c = csv(line); if (!c[ti2] || !c[si2]) continue;
      let a = byTrip.get(c[ti2]); if (!a) byTrip.set(c[ti2], a = []); a.push([+c[qi] || 0, '#' + h32(stopBase(c[si2]))]); }
    for (const [t, a] of byTrip) { a.sort((x, y) => x[0] - y[0]); seqOf.set(t, a.map((x) => x[1]).join(',')); } }
  let trips = null;
  if (tripsPath && existsSync(tripsPath)) { const rows = ['shape_id,seq'], seenSeq = new Set(); let ti, si, f2 = true;
    for await (const line of createInterface({ input: createReadStream(tripsPath) })) {
      if (f2) { const th = csv(line); ti = th.indexOf('trip_id'); si = th.indexOf('shape_id'); f2 = false; continue; }
      const c = csv(line); const sq = seqOf.get(c[ti]); if (sq && c[si] && remap.has(c[si]) && !seenSeq.has(sq)) { seenSeq.add(sq); rows.push(`${remap.get(c[si])},${sq}`); } }
    trips = rows.join('\n') + '\n'; }
  return { perShape, trips, kept: n, total: byId.size, seqs: trips ? trips.split('\n').length - 2 : 0 };
}
export async function buildPfaedle(B, feeds, cc, pbf, prog = () => {}) {
  if (!pbf || !existsSync(pbf)) throw new Error('carte OpenStreetMap absente pour pfaedle');
  let bytes = 0, count = 0; const fails = [];
  for (const f of feeds) {
    prog(30, `pfaedle : ${f.name || f.id}`);
    const D = `/tmp/pfaedle-${cc}-${f.id}-${Date.now()}`;
    mkdirSync(`${D}/gtfs`, { recursive: true }); mkdirSync(`${D}/out`, { recursive: true });
    // GTFS : fichier importé lu dans R2, sinon téléchargement avec la clé API de la source
    let zip = null;
    if (f.uploaded) { const o = await B.get(`gtfs/${f.id}.zip`).catch(() => null); if (o) zip = Buffer.from(await o.arrayBuffer()); }
    else if (f.url) { const [u, h] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-indexer' });
      const r = await fetch(u, { headers: h, redirect: 'follow' }).catch(() => null);
      if (r && r.ok) zip = Buffer.from(await r.arrayBuffer()); else fails.push(`${f.id} : téléchargement GTFS impossible (${r ? 'HTTP ' + r.status : 'réseau'})`); }
    if (!zip) { if (!f.uploaded && !f.url) fails.push(`${f.id} : aucune adresse GTFS`); if (f.uploaded) fails.push(`${f.id} : fichier importé introuvable dans R2`); console.error(`pfaedle ${f.id} : GTFS indisponible`); continue; }
    writeFileSync(`${D}/gtfs/feed.zip`, zip);
    // -D : remplace aussi les shapes déjà présents dans le GTFS, pour que tous les tracés suivent OSM
    const ok = await run('docker', ['run', '--rm', '--name', `pfaedle-${cc}`,
      '-v', `${pbf}:/osm/map.osm.pbf:ro`, '-v', `${D}/gtfs:/gtfs`, '-v', `${D}/out:/gtfs-out`,
      '--user', `${process.getuid()}:${process.getgid()}`, 'ghcr.io/ad-freiburg/pfaedle:latest', '-D', '-x', '/osm/map.osm.pbf', '-i', '/gtfs/feed.zip']);
    const shp = `${D}/out/shapes.txt`, trp = `${D}/out/trips.txt`;
    if (!ok || !existsSync(shp)) { fails.push(`${f.id} : aucun shapes.txt produit`); console.error(`pfaedle ${f.id} : aucun shapes.txt produit`); continue; }
    const stp = `${D}/out/stop_times.txt`; const cp = await compact(shp, existsSync(trp) ? trp : null, existsSync(stp) ? stp : null);
    // Un membre Brotli 11 par tracé, concaténés dans shapes.txt.br + index des positions :
    // le téléphone télécharge par Range uniquement le tracé du parcours sélectionné.
    const parts = [], index = {}, packs = {}; let offset = 0, rawLen = 0;
    for (const [nid, txt, first] of cp.perShape) { const b = await br11(Buffer.from(txt));
      const rk = Math.floor(+first[1] * 2) + '_' + Math.floor(+first[0] * 2);
      const pk = packs[rk] || (packs[rk] = { parts: [], off: 0 });
      index[nid] = [offset, b.length, rk, pk.off]; pk.parts.push(b); pk.off += b.length;
      parts.push(b); offset += b.length; rawLen += txt.length; }
    const br = Buffer.concat(parts);
    /* un fichier par région : le téléphone télécharge en une fois tous les tracés de ses parcours */
    for (const [rk, pk] of Object.entries(packs)) { const pb = Buffer.concat(pk.parts);
      await B.put(`geo/${cc}/pfaedle/${f.id}/reg/${rk}.br`, pb, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'no-cache' } });
      bytes += pb.length; }
    // Correspondance suite d'arrêts → tracé fusionnée dans l'index (plus de trips.txt séparé)
    const seqMap = {}; if (cp.trips) for (const l of cp.trips.split('\n').slice(1)) { const i = l.indexOf(','); if (i > 0) seqMap[l.slice(i + 1)] = l.slice(0, i); }
    const ibr = await br11(Buffer.from(JSON.stringify({ s: index, q: seqMap })));
    console.log(`pfaedle ${f.id} : compactage ${cp.total} tracés → ${cp.kept} uniques, ${cp.seqs} suites d'arrêts, ${rawLen} octets avant Brotli`);
    await B.put(`geo/${cc}/pfaedle/${f.id}/shapes.txt.br`, br, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'no-cache' } });
    await B.put(`geo/${cc}/pfaedle/${f.id}/shapes-index.json.br`, ibr, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'no-cache' } });
    bytes += br.length + ibr.length;
    console.log(`pfaedle ${f.id} : shapes.txt ${rawLen} octets → Brotli 11 par tracé : ${br.length} octets, index ${ibr.length} octets`);
    count++;
    try { rmSync(D, { recursive: true, force: true }); } catch {} // nettoyage best-effort, jamais un échec
  }
  if (feeds.length && !count) throw new Error(fails.join(' ; ') || 'aucun tracé produit');
  if (fails.length) console.error('pfaedle, sources en échec : ' + fails.join(' ; '));
  return { bytes, count };
}
