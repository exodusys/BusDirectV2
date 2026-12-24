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
import { createHash } from 'node:crypto'; /* v425 : clés de déduplication hachées, plus de chaînes géantes */
import { withAuth } from '../auth.js';
/* v384 : Brotli 11 borné à 8 (file à curseur), packs régionaux en parallèle */
const brSem = (() => { let busy = 0, head = 0; const q = [];
  return { slot: () => (busy < 8 ? (busy++, Promise.resolve()) : new Promise((r) => q.push(r))),
    free: () => { if (head < q.length) { const r = q[head++]; if (head > 1024 && head * 2 > q.length) { q.splice(0, head); head = 0; } r(); } else busy--; } }; })();
const br11 = async (b) => { await brSem.slot();
  try { return await new Promise((res, rej) => brotliCompress(b, { params: { [ZC.BROTLI_PARAM_QUALITY]: 11, [ZC.BROTLI_PARAM_LGWIN]: 24, [ZC.BROTLI_PARAM_SIZE_HINT]: b.length } }, (e, x) => (e ? rej(e) : res(x)))); }
  finally { brSem.free(); } };
const run = (cmd, args) => new Promise((res) => { const ch = spawn(cmd, args, { stdio: 'inherit' }); ch.on('exit', (c) => res(c === 0)); ch.on('error', () => res(false)); });

// Compactage avant stockage v470 : AUCUNE simplification (tous les sommets pfaedle gardés),
// coordonnées 6 décimales (~0,1 m) encodées en binaire delta-varint (format f:3),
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
export async function compact(shapesPath, tripsPath, stopTimesPath, stopsPath) {
  // Lecture en flux : shapes.txt suisse dépasse 512 Mo, impossible en une seule chaîne
  const byId = new Map(); let a, b, d, e, first = true;
  for await (const line of createInterface({ input: createReadStream(shapesPath) })) {
    if (first) { const sh = csv(line); a = sh.indexOf('shape_id'); b = sh.indexOf('shape_pt_lat'); d = sh.indexOf('shape_pt_lon'); e = sh.indexOf('shape_pt_sequence'); first = false; continue; }
    const c = csv(line); if (!c[a]) continue;
    let arr = byId.get(c[a]); if (!arr) byId.set(c[a], arr = []); arr.push([+c[e] || 0, +c[d], +c[b]]); }
  const simp = (pts) => pts.filter((p, i) => !i || p[0] !== pts[i - 1][0] || p[1] !== pts[i - 1][1]); /* v470 : géométrie exacte, doublons exacts seuls retirés */
  const seen = new Map(), remap = new Map(), perShape = [];
  let n = 0;
  for (const [id, rows] of byId) { rows.sort((x, y) => x[0] - y[0]);
    const pts = simp(rows.map((r) => [r[1], r[2]])).map(([lo, la]) => [lo.toFixed(6), la.toFixed(6)]);
    const key = createHash('sha1').update(pts.map((q) => q.join(',')).join(';')).digest('hex'); /* v425 */
    if (seen.has(key)) { remap.set(id, seen.get(key)); continue; }
    const nid = String(++n); seen.set(key, nid); remap.set(id, nid);
    perShape.push([nid, pts.map(([lo, la]) => [+lo, +la])]); }
  // Clé par suite d'arrêts : l'identifiant de course du moteur du téléphone ne correspond pas
  // toujours à celui du GTFS pfaedle (versions différentes), la suite d'arrêts, elle, correspond.
  const stopCoord = new Map();
  if (stopsPath && existsSync(stopsPath)) { let ii, la2, lo2, f0 = true;
    for await (const line of createInterface({ input: createReadStream(stopsPath) })) {
      if (f0) { const th = csv(line); ii = th.indexOf('stop_id'); la2 = th.indexOf('stop_lat'); lo2 = th.indexOf('stop_lon'); f0 = false; continue; }
      const c = csv(line); if (c[ii] && c[la2] && c[lo2]) stopCoord.set(c[ii], [+c[lo2], +c[la2]]); } }
  const byTrip = new Map();
  if (stopTimesPath && existsSync(stopTimesPath)) { let ti2, si2, qi, f3 = true;
    for await (const line of createInterface({ input: createReadStream(stopTimesPath) })) {
      if (f3) { const th = csv(line); ti2 = th.indexOf('trip_id'); si2 = th.indexOf('stop_id'); qi = th.indexOf('stop_sequence'); f3 = false; continue; }
      const c = csv(line); if (!c[ti2] || !c[si2]) continue;
      let a = byTrip.get(c[ti2]); if (!a) byTrip.set(c[ti2], a = []); a.push([+c[qi] || 0, c[si2]]); }
    for (const a of byTrip.values()) a.sort((x, y) => x[0] - y[0]); }
  const shapePts = new Map(perShape);
  // Projection monotone d'un arrêt sur le tracé : point le plus proche à partir de l'arrêt précédent
  const projIdx = (pts, s, from) => { let bi = from, bd = Infinity;
    for (let i = from; i < pts.length; i++) { const dd = (pts[i][0] - s[0]) ** 2 + (pts[i][1] - s[1]) ** 2;
      if (dd < bd) { bd = dd; bi = i; } else if (i > bi + 60 && dd > bd * 4) break; }
    let best = pts[bi], bdd = bd;
    for (const j of [bi - 1, bi]) { if (j < 0 || j + 1 >= pts.length) continue;
      const [x0, y0] = pts[j], dx = pts[j + 1][0] - x0, dy = pts[j + 1][1] - y0, L = dx * dx + dy * dy || 1e-12;
      const t = Math.max(0, Math.min(1, ((s[0] - x0) * dx + (s[1] - y0) * dy) / L));
      const q = [x0 + dx * t, y0 + dy * t], dd = (q[0] - s[0]) ** 2 + (q[1] - s[1]) ** 2;
      if (dd < bdd) { bdd = dd; best = q; } }
    return [bi, [+best[0].toFixed(6), +best[1].toFixed(6)]]; };
  // Découpage en tronçons entre arrêts consécutifs, dédupliqués comme les tracés OSM :
  // le même bout de route partagé par plusieurs lignes n'est stocké qu'une fois.
  const segSeen = new Map(), segments = []; let segN = 0;
  const segId = (pts) => { const key = createHash('sha1').update(pts.map((q) => q[0].toFixed(6) + ',' + q[1].toFixed(6)).join(';')).digest('hex'); /* v425 */
    let id = segSeen.get(key); if (id) return id;
    id = String(++segN); segSeen.set(key, id);
    /* v470 format f:3 binaire : id varint (contrôle d'index périmé), nombre de points,
       premier point lat/lon en zigzag 1e-6°, puis deltas zigzag. Tous les sommets gardés,
       plus compact que le texte malgré la précision x10. */
    const bytes = []; const put = (x) => { x >>>= 0; while (x > 127) { bytes.push((x & 127) | 128); x >>>= 7; } bytes.push(x); };
    const zz = (x) => put((x << 1) ^ (x >> 31));
    put(+id); put(pts.length); let pl = 0, pn = 0;
    for (const [lo, la] of pts) { const a = Math.round(la * 1e6), b = Math.round(lo * 1e6); zz(a - pl); zz(b - pn); pl = a; pn = b; }
    segments.push([id, Buffer.from(bytes), pts[0]]);
    return id; };
  const seqMap = {}; let seqs = 0;
  if (tripsPath && existsSync(tripsPath)) { let ti, si, f2 = true;
    for await (const line of createInterface({ input: createReadStream(tripsPath) })) {
      if (f2) { const th = csv(line); ti = th.indexOf('trip_id'); si = th.indexOf('shape_id'); f2 = false; continue; }
      const c = csv(line), stops = byTrip.get(c[ti]);
      if (!stops || !stops.length || !c[si] || !remap.has(c[si])) continue;
      const seq = stops.map((x) => '#' + h32(stopBase(x[1]))).join(',');
      if (seqMap[seq]) continue;
      const pts = shapePts.get(remap.get(c[si])); if (!pts || pts.length < 2) continue;
      const coords = stops.map((x) => stopCoord.get(x[1]));
      if (coords.some((x) => !x) || coords.length < 2) { seqMap[seq] = [segId(pts)]; seqs++; continue; } // repli : tracé entier en un tronçon
      const cuts = []; let from = 0;
      for (const s of coords) { const [bi, q] = projIdx(pts, s, from); cuts.push([bi, q]); from = bi; }
      const ids = [];
      for (let k = 0; k + 1 < cuts.length; k++) { const [ia, qa] = cuts[k], [ib, qb] = cuts[k + 1];
        const seg = ib > ia ? [qa, ...pts.slice(ia + 1, ib), qb] : [qa, qb];
        ids.push(segId(seg)); }
      seqMap[seq] = ids; seqs++; } }
  return { segments, seqMap, kept: n, total: byId.size, seqs };
}
export async function buildPfaedle(B, feeds, cc, pbf, prog = () => {}) {
  if (!pbf || !existsSync(pbf)) throw new Error('carte OpenStreetMap absente pour pfaedle');
  let bytes = 0, count = 0; const fails = [];
  await run('docker', ['pull', '-q', 'ghcr.io/ad-freiburg/pfaedle:latest']); /* v424 : image une fois, pas de course au premier pull parallèle */
  let fi = 0;
  const oneFeed = async (f) => { /* v424 : sources en parallèle borné (2), noms/dossiers distincts */
    prog(30, `pfaedle : ${f.name || f.id}`);
    const D = `/tmp/pfaedle-${cc}-${f.id}-${Date.now()}`;
    mkdirSync(`${D}/gtfs`, { recursive: true }); mkdirSync(`${D}/out`, { recursive: true });
    // GTFS : fichier importé lu dans R2, sinon téléchargement avec la clé API de la source
    let zip = null;
    if (f.uploaded) { const o = await B.get(`gtfs/${f.id}.zip`).catch(() => null); if (o) zip = Buffer.from(await o.arrayBuffer()); }
    else if (f.url) { const [u, h] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-indexer' });
      /* v384 : délai d'inactivité 60 s, relancé à chaque morceau reçu */
      const ac = new AbortController(); let tt = null;
      const arm = () => { clearTimeout(tt); tt = setTimeout(() => ac.abort(new Error('délai dépassé')), 60000); }; arm();
      try {
        const r = await fetch(u, { headers: h, redirect: 'follow', signal: ac.signal }).catch(() => null);
        if (r && r.ok) { const chunks = []; for await (const c of r.body) { arm(); chunks.push(c); } zip = Buffer.concat(chunks.map((c) => Buffer.from(c.buffer, c.byteOffset, c.byteLength))); }
        else fails.push(`${f.id} : téléchargement GTFS impossible (${r ? 'HTTP ' + r.status : 'réseau'})`);
      } catch { fails.push(`${f.id} : téléchargement GTFS interrompu (délai)`); }
      finally { clearTimeout(tt); } }
    if (!zip) { if (!f.uploaded && !f.url) fails.push(`${f.id} : aucune adresse GTFS`); if (f.uploaded) fails.push(`${f.id} : fichier importé introuvable dans R2`); console.error(`pfaedle ${f.id} : GTFS indisponible`); return; }
    writeFileSync(`${D}/gtfs/feed.zip`, zip);
    // -D : remplace aussi les shapes déjà présents dans le GTFS, pour que tous les tracés suivent OSM
    const ok = await run('docker', ['run', '--rm', '--name', `pfaedle-${cc}-${String(f.id).replace(/[^a-zA-Z0-9_.-]/g, '-')}`,
      '-v', `${pbf}:/osm/map.osm.pbf:ro`, '-v', `${D}/gtfs:/gtfs`, '-v', `${D}/out:/gtfs-out`,
      '--user', `${process.getuid()}:${process.getgid()}`, 'ghcr.io/ad-freiburg/pfaedle:latest', '-D', '-x', '/osm/map.osm.pbf', '-i', '/gtfs/feed.zip']);
    const shp = `${D}/out/shapes.txt`, trp = `${D}/out/trips.txt`;
    if (!ok || !existsSync(shp)) { fails.push(`${f.id} : aucun shapes.txt produit`); console.error(`pfaedle ${f.id} : aucun shapes.txt produit`); return; }
    const stp = `${D}/out/stop_times.txt`, sop = `${D}/out/stops.txt`; const cp = await compact(shp, existsSync(trp) ? trp : null, existsSync(stp) ? stp : null, existsSync(sop) ? sop : null);
    // Tronçons uniques entre arrêts concaténés en texte dans le pack de leur région, puis UN seul
    // Brotli 11 pour tout le pack : le téléphone télécharge ce seul fichier régional pour tous ses
    // parcours enregistrés, donc compresser tronçon par tronçon gaspillait la répétition des
    // coordonnées entre tronçons (Genève mesurée le 2026-12-20 : 3,15 Mo en membres séparés,
    // 0,15 Mo en un seul membre sur les mêmes tracés). index : [longueur brute, région, offset brut].
    if (!cp.segments.length || !cp.seqs) { fails.push(`${f.id} : aucun tronçon pfaedle produit, anciens tracés conservés`); console.error(`pfaedle ${f.id} : 0 tronçon, rien écrit`); return; } /* v429 : jamais un index vide par-dessus les bons tracés */
    const index = {}, packs = {}; let rawLen = 0;
    for (const [nid, txt, first] of cp.segments) { const b = Buffer.isBuffer(txt) ? txt : Buffer.from(txt); /* v470 : tronçons binaires f:3 */
      const rk = Math.floor(first[1] * 2) + '_' + Math.floor(first[0] * 2);
      const pk = packs[rk] || (packs[rk] = { parts: [], off: 0 });
      index[nid] = [b.length, rk, pk.off]; pk.parts.push(b); pk.off += b.length; rawLen += b.length; }
    let packBytes = 0;
    const ibrP = br11(Buffer.from(JSON.stringify({ s: index, q: cp.seqMap, f: 3 }))); // f:3 = tronçons binaires exacts 1e-6° dans un seul Brotli, offsets bruts (f:2 texte lu en repli) ; v384 : index compressé pendant les packs
    { const entries = Object.entries(packs); let nx = 0;
      await Promise.all([...Array(Math.min(4, entries.length || 1))].map(async () => { /* v384 : packs 4 à la fois */
        while (nx < entries.length) { const [rk, pk] = entries[nx++];
          const pb = await br11(Buffer.concat(pk.parts));
          await B.put(`geo/${cc}/pfaedle/${f.id}/reg/${rk}.br`, pb, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'no-cache' } });
          bytes += pb.length; packBytes += pb.length; } })); }
    const ibr = await ibrP;
    console.log(`pfaedle ${f.id} : ${cp.total} tracés → ${cp.kept} uniques, ${cp.seqs} suites d'arrêts, ${cp.segments.length} tronçons uniques, ${rawLen} octets avant Brotli`);
    await B.put(`geo/${cc}/pfaedle/${f.id}/shapes-index.json.br`, ibr, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'no-cache' } });
    bytes += ibr.length;
    console.log(`pfaedle ${f.id} : tronçons Brotli 11 en ${Object.keys(packs).length} packs régionaux : ${packBytes} octets, index ${ibr.length} octets`);
    count++;
    try { rmSync(D, { recursive: true, force: true }); } catch {} // nettoyage best-effort, jamais un échec
  };
  await Promise.all([...Array(Math.min(2, feeds.length || 1))].map(async () => { while (fi < feeds.length) await oneFeed(feeds[fi++]); }));
  if (!feeds.length) throw new Error('aucun horaire GTFS installé pour ce pays'); if (!count) throw new Error(fails.join(' ; ') || 'aucun tracé produit');
  if (fails.length) console.error('pfaedle, sources en échec : ' + fails.join(' ; '));
  return { bytes, count, fails }; /* v429 : échecs partiels remontés, geo refuse alors d'écraser le moteur */
}
