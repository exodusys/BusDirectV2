// Chemins à pied (option « Chemins à pied » de la page Adresses & lieux) :
// réseau piéton d'OpenStreetMap (trottoirs, chemins, places piétonnes, escaliers, passages, quais, rues) découpé en zones
// de 0,02° (≈ 2 km) → geo/<CC>/walk/<lat>_<lon>.json (compressé). L'app calcule le vrai chemin à pied avec ces zones.
// © contributeurs OpenStreetMap (ODbL)
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { createHash } from 'node:crypto';
import { gzip } from 'node:zlib';
import { existsSync, rmSync } from 'node:fs';

export const WALK_STEP = 50; // 1 / 0,02°
const gz = (b) => new Promise((res, rej) => gzip(b, { level: 9, memLevel: 9 }, (e, x) => (e ? rej(e) : res(x))));
const KEEP = ['highway', 'sidewalk', 'sidewalk:both', 'sidewalk:left', 'sidewalk:right', 'footway', 'railway', 'public_transport', 'indoor', 'conveying', 'foot', 'access', 'level', 'ramp', 'ramp:wheelchair', 'incline', 'wheelchair'];
const HW = 'footway,pedestrian,path,steps,corridor,living_street,elevator,cycleway,residential,service,track,unclassified,tertiary,tertiary_link,secondary,secondary_link,primary,primary_link,platform,road';
function enc5(coords) { let out = '', pl = 0, pn = 0;
  const e = (v) => { v = v < 0 ? ~(v << 1) : v << 1; let s = ''; while (v >= 0x20) { s += String.fromCharCode((0x20 | (v & 0x1f)) + 63); v >>= 5; } return s + String.fromCharCode(v + 63); };
  for (const [lo, la] of coords) { const a = Math.round(la * 1e5), b = Math.round(lo * 1e5); out += e(a - pl) + e(b - pn); pl = a; pn = b; } return out; }
const run = (cmd, args) => new Promise((res, rej) => { const ch = spawn(cmd, args, { stdio: 'inherit' }); ch.on('exit', (c) => (c === 0 ? res() : rej(new Error(cmd + ' : code ' + c)))); ch.on('error', rej); });

export async function buildWalk(B, cc, pbf, prog = () => {}) {
  if (!pbf || !existsSync(pbf)) throw new Error('carte OpenStreetMap absente');
  const f = `/tmp/walk-${cc}.osm.pbf`;
  prog(5, 'chemins à pied : filtrage de la carte');
  await run('osmium', ['tags-filter', pbf, `w/highway=${HW}`, 'w/railway=platform', 'w/public_transport=platform', 'n/highway=elevator', '-o', f, '--overwrite']);
  prog(25, 'chemins à pied : découpage en zones');
  const tiles = new Map(); let n = 0;
  const ch = spawn('osmium', ['export', f, '-f', 'geojsonseq', '--geometry-types=linestring,point', '-x', 'print_record_separator=false', '-o', '-'], { stdio: ['ignore', 'pipe', 'inherit'] });
  for await (const line of createInterface({ input: ch.stdout })) {
    if (!line) continue; let ft; try { ft = JSON.parse(line); } catch { continue; }
    const p = ft.properties || {}, g = ft.geometry?.coordinates;
    if (ft.geometry?.type === 'Point') { // ascenseur (nœud OSM highway=elevator)
      if (p.highway !== 'elevator' || !g) continue; const k = Math.floor(g[1] * WALK_STEP) + '_' + Math.floor(g[0] * WALK_STEP);
      let a = tiles.get(k); if (!a) tiles.set(k, (a = [])); a.push(['E', +g[0].toFixed(5), +g[1].toFixed(5), p.level || '']); continue; }
    if (!g || g.length < 2) continue;
    if (/^(no|private)$/.test(p.foot || '') || /^(private|no)$/.test(p.access || '')) continue;
    const t = {}; for (const k of KEEP) if (p[k] != null) t[k] = p[k];
    const way = [t, enc5(g)], seen = new Set();
    for (const [lo, la] of g) { const k = Math.floor(la * WALK_STEP) + '_' + Math.floor(lo * WALK_STEP); if (seen.has(k)) continue; seen.add(k);
      let a = tiles.get(k); if (!a) tiles.set(k, (a = [])); a.push(way); }
    if (++n % 200000 === 0) prog(25 + Math.min(30, n / 200000), `chemins à pied : ${n.toLocaleString('fr-CH')} tronçons lus`);
  }
  await new Promise((r) => ch.on('close', r));
  rmSync(f, { force: true });
  // écriture : seulement les zones qui ont changé (empreinte gardée dans walk/manifest.json)
  const pre = `geo/${cc}/walk/`, mo = await B.get(pre + 'manifest.json').catch(() => null);
  let old = {}; if (mo) { try { old = JSON.parse(await mo.text()); } catch {} }
  const man = {}, list = [...tiles.entries()]; let i = 0, done = 0, written = 0, bytes = 0, total = 0;
  await Promise.all(Array.from({ length: 48 }, async () => { while (i < list.length) { const [k, ways] = list[i++];
    const body = JSON.stringify(ways), h = createHash('sha1').update(body).digest('hex').slice(0, 12), o = String(old[k] || '').split(':');
    if (o[0] === h && +o[1]) { man[k] = old[k]; total += +o[1]; }
    else { const z = await gz(body); bytes += z.length; total += z.length; written++; man[k] = h + ':' + z.length;
      await B.put(pre + k + '.json', z, { httpMetadata: { contentType: 'application/json', contentEncoding: 'gzip', cacheControl: 'public, max-age=86400' } }); }
    if (++done % 500 === 0) prog(60 + (done / list.length) * 35, `chemins à pied : ${done.toLocaleString('fr-CH')}/${list.length.toLocaleString('fr-CH')} zones`); } }));
  const gone = Object.keys(old).filter((k) => !man[k]).map((k) => pre + k + '.json');
  for (let j = 0; j < gone.length; j += 1000) await B.delete(gone.slice(j, j + 1000)).catch(() => {});
  await B.put(pre + 'manifest.json', JSON.stringify(man), { httpMetadata: { contentType: 'application/json', cacheControl: 'no-cache' } });
  console.log(`${cc} : ${list.length} zones de chemins à pied (${written} écrites, ${gone.length} supprimées, ${n} tronçons)`);
  return { tiles: list.length, written, bytes: total };
}
export async function removeWalk(B, cc) {
  const pre = `geo/${cc}/walk/`; const keys = []; let cur;
  do { const l = await B.list({ prefix: pre, cursor: cur, limit: 1000 }); l.objects.forEach((o) => keys.push(o.key)); cur = l.truncated ? l.cursor : null; } while (cur);
  for (let j = 0; j < keys.length; j += 1000) await B.delete(keys.slice(j, j + 1000)).catch(() => {});
}
