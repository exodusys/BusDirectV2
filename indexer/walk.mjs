// Chemins à pied (option « Chemins à pied » de la page Adresses & lieux) :
// réseau piéton d'OpenStreetMap (trottoirs, chemins, places piétonnes, escaliers, passages, quais, rues) découpé en zones
// de 0,02° (≈ 2 km) → geo/<CC>/walk/<lat>_<lon>.json (compressé). L'app calcule le vrai chemin à pied avec ces zones.
// © contributeurs OpenStreetMap (ODbL)
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { createHash } from 'node:crypto';
import { existsSync, rmSync } from 'node:fs';

export const WALK_STEP = 50; // 1 / 0,02°
/* v384 : gz mort retiré (Brotli qualité par défaut, jamais appelé) */
const KEEP = ['highway', 'sidewalk', 'sidewalk:both', 'sidewalk:left', 'sidewalk:right', 'footway', 'railway', 'public_transport', 'indoor', 'conveying', 'foot', 'access', 'level', 'ramp', 'ramp:wheelchair', 'incline', 'wheelchair'];
const HW = 'footway,pedestrian,path,steps,corridor,living_street,elevator,cycleway,residential,service,track,unclassified,tertiary,tertiary_link,secondary,secondary_link,primary,primary_link,platform,road';
function enc5(coords) { let out = '', pl = 0, pn = 0;
  const e = (v) => { v = v < 0 ? ~(v << 1) : v << 1; let s = ''; while (v >= 0x20) { s += String.fromCharCode((0x20 | (v & 0x1f)) + 63); v >>= 5; } return s + String.fromCharCode(v + 63); };
  for (const [lo, la] of coords) { const a = Math.round(la * 1e5), b = Math.round(lo * 1e5); out += e(a - pl) + e(b - pn); pl = a; pn = b; } return out; }
const run = (cmd, args) => new Promise((res, rej) => { const ch = spawn(cmd, args, { stdio: 'inherit' }); ch.on('exit', (c) => (c === 0 ? res() : rej(new Error(cmd + ' : code ' + c)))); ch.on('error', rej); });

// Classe de marche de chaque tronçon (ce que l'app utilise pour choisir le chemin) au lieu de toutes les étiquettes OSM
export const WCLS = [{ highway: 'footway' }, { railway: 'platform' }, { highway: 'steps' }, { highway: 'steps', conveying: 'yes' }, { highway: 'cycleway', foot: 'yes' }, { highway: 'cycleway' },
  { highway: 'living_street' }, { highway: 'residential', sidewalk: 'both' }, { highway: 'residential' }, { highway: 'primary', sidewalk: 'both' }, { highway: 'primary' }];
function clsOf(t) { const h = t.highway || '', sw = /both|left|right|yes|separate/.test(t.sidewalk || t['sidewalk:both'] || t['sidewalk:left'] || t['sidewalk:right'] || '');
  if (t.conveying && t.conveying !== 'no') return 3; if (h === 'steps') return 2;
  if (t.railway === 'platform' || t.public_transport === 'platform' || h === 'platform') return 1;
  if (t.indoor === 'corridor' || /footway|pedestrian|path|corridor|elevator/.test(h) || t.footway === 'sidewalk' || t.footway === 'crossing') return 0;
  if (h === 'cycleway') return /yes|designated|permissive/.test(t.foot || '') ? 4 : 5;
  if (h === 'living_street') return 6; if (/residential|service|track|unclassified|road/.test(h)) return sw ? 7 : 8; return sw ? 9 : 10; }
// Réseau piéton du pays → section binaire du moteur (plus de zones walk/ séparées).
// Compression v469 : coordonnées entières 1e-5° (≈1,1 m, avant 2e-5° ≈2,2 m), tracés simplifiés à ≈2,5 m (avant ≈6 m) en gardant tous les carrefours, colonnes séparées, ordre géographique. Le décodeur téléphone lit déjà l'unité (U=1 au lieu de 2).
export async function buildWalk(B, cc, pbf, prog = () => {}, stopsP = []) { // stopsP : liste des arrêts ou promesse (tracés calculés en même temps)
  if (!pbf || !existsSync(pbf)) throw new Error('carte OpenStreetMap absente');
  const f = `/tmp/walk-${cc}.osm.pbf`;
  prog(5, 'chemins à pied : filtrage de la carte');
  await run('osmium', ['tags-filter', pbf, `w/highway=${HW}`, 'w/railway=platform', 'w/public_transport=platform', 'n/highway=elevator', '-t', '-f', 'pbf,compress=lz4', '-o', f, '--overwrite']); /* v430 : -t retire les étiquettes des nœuds référencés ; v425 avait mis -R (--omit-referenced) qui SUPPRIME ces nœuds : les chemins perdaient leur géométrie, Suisse publiée avec 3 tronçons à pied le 24.12 à 04 h 02 */
  prog(25, 'chemins à pied : lecture');
  const ways = [], elev = [], use = new Map(), K = (a, b) => (a + 9e6) * 4e7 + (b + 1.8e7); let n = 0, seen = 0; /* v430 : seen = tronçons exportés par osmium, avant tout filtre */
  const ch = spawn('osmium', ['export', f, '-f', 'geojsonseq', '--geometry-types=linestring,point', '-x', 'print_record_separator=false', '-o', '-'], { stdio: ['ignore', 'pipe', 'inherit'] });
  for await (const line of createInterface({ input: ch.stdout })) {
    if (!line) continue; let ft; try { ft = JSON.parse(line); } catch { continue; }
    const p = ft.properties || {}, g = ft.geometry?.coordinates; if (ft.geometry?.type !== 'Point') seen++; /* v430 */
    if (ft.geometry?.type === 'Point') { if (p.highway === 'elevator' && g) elev.push([Math.round(g[1] * 1e5), Math.round(g[0] * 1e5)]) /* v469 */; continue; }
    if (!g || g.length < 2) continue;
    if (/^(no|private)$/.test(p.foot || '') || /^(private|no)$/.test(p.access || '')) continue;
    const c = clsOf(p), pts = [];
    for (const [lo, la] of g) { const a = Math.round(la * 1e5), b = Math.round(lo * 1e5), l = pts[pts.length - 1]; /* v469 : unités de 1e-5° (≈1,1 m) */ if (l && l[0] === a && l[1] === b) continue; pts.push([a, b]); }
    if (pts.length < 2) continue;
    ways.push([c, pts]);
    if (++n % 200000 === 0) prog(25 + Math.min(30, n / 200000), `chemins à pied : ${n.toLocaleString('fr-CH')} tronçons lus`);
  }
  const expCode = await new Promise((r) => ch.on('close', r)); /* v430 : échec d'export nommé, plus lu comme un réseau vide */
  rmSync(f, { force: true });
  if (expCode !== 0) throw new Error(`chemins à pied : osmium export code ${expCode}`);
  console.log(`${cc} : chemins à pied — ${seen} tronçons exportés, ${ways.length} avec géométrie, ${elev.length} ascenseurs`); /* v430 : preuve dans le journal */
  if (seen > 100 && ways.length < seen / 2) throw new Error(`chemins à pied : géométrie absente (${ways.length}/${seen} tronçons utilisables), ancien moteur conservé`); /* v430 : garde anti -R et assimilés */
  // zones utiles : seulement les chemins à moins d'environ 500 m d'un arrêt
  { const stops = (await stopsP) || [], near = new Set();
    // cases de 0,0025° (≈ 280 m × 190 m) : arrêt ± 2 cases → chemins à environ 500 m d'un arrêt au plus
    for (const [lo, la] of stops) { const a = Math.floor(la * 400), b = Math.floor(lo * 400); for (let i = -2; i <= 2; i++) for (let j = -2; j <= 2; j++) near.add((a + i) * 1000000 + (b + j)); }
    if (near.size) { const beforeNear = ways.length; let k = 0; for (const w of ways) if (w[1].some(([a, b]) => near.has(Math.floor(a / 250) * 1000000 + Math.floor(b / 250)) /* v469 : case 0,0025° inchangée */)) ways[k++] = w; ways.length = k;
      console.log(`${cc} : chemins à pied — ${ways.length}/${beforeNear} tronçons à moins d'environ 500 m d'un arrêt (${stops.length} arrêts)`); /* v430 */
      if (beforeNear > 10000 && ways.length < beforeNear / 1000) throw new Error(`chemins à pied : presque rien près des arrêts (${ways.length}/${beforeNear}), ancien moteur conservé`);
      if (stops.length > 1000 && ways.length < 1000) throw new Error(`chemins à pied : ${ways.length} tronçons pour ${stops.length} arrêts, ancien moteur conservé`); } } /* v430 : filtre quasi vide ou export tronqué = échec, pas un succès (petits pays : seuil arrêts) */
  for (const [, pts] of ways) for (const [a, b] of pts) { const k = K(a, b); use.set(k, (use.get(k) || 0) + 1); }
  // tronçons OSM bout à bout (même classe, point commun à 2 tronçons seulement) réunis en un seul : points de jonction et en-têtes en moins
  { const ends = new Map(), dead = new Uint8Array(ways.length), add = (k, i) => (ends.get(k) || ends.set(k, []).get(k)).push(i); let merged = 0;
    ways.forEach((w, i) => { const p = w[1]; add(K(p[0][0], p[0][1]), i); add(K(p[p.length - 1][0], p[p.length - 1][1]), i); });
    for (let i = 0; i < ways.length; i++) { if (dead[i]) continue; const w = ways[i]; let grown = true;
      while (grown) { grown = false;
        for (const side of [1, 0]) { const pts = w[1], e = side ? pts[pts.length - 1] : pts[0], k = K(e[0], e[1]); if (use.get(k) !== 2) continue;
          const j = (ends.get(k) || []).find((x) => x !== i && !dead[x] && ways[x][0] === w[0]); if (j == null) continue;
          let q = ways[j][1]; const qs = K(q[0][0], q[0][1]) === k;
          if (side) { if (!qs) q = q.slice().reverse(); w[1] = pts.concat(q.slice(1)); } else { if (qs) q = q.slice().reverse(); w[1] = q.concat(pts.slice(1)); }
          dead[j] = 1; use.set(k, 1); merged++; const fe = side ? w[1][w[1].length - 1] : w[1][0], Lf = ends.get(K(fe[0], fe[1])); if (Lf) { const ix = Lf.indexOf(j); if (ix >= 0) Lf[ix] = i; }
          grown = true; } } }
    if (merged) { let k = 0; for (let i = 0; i < ways.length; i++) if (!dead[i]) ways[k++] = ways[i]; ways.length = k; }
    console.log(`${cc} : chemins à pied — ${merged} tronçons réunis bout à bout`); }
  prog(60, 'chemins à pied : simplification');
  // simplification entre carrefours (les points partagés par plusieurs tronçons sont toujours gardés : le réseau reste relié)
  let before = 0, after = 0;
  for (const w of ways) { const p = w[1], kx = Math.cos(p[0][0] / 1e5 * Math.PI / 180) /* v469 */, keep = new Uint8Array(p.length); before += p.length;
    keep[0] = keep[p.length - 1] = 1; for (let i = 1; i < p.length - 1; i++) if (use.get(K(p[i][0], p[i][1])) > 1) keep[i] = 1;
    let s = 0; for (let e = 1; e < p.length; e++) { if (!keep[e]) continue; const st = [[s, e]];
      while (st.length) { const [a, b] = st.pop(); const ax = p[a][1] * kx, ay = p[a][0], dx = p[b][1] * kx - ax, dy = p[b][0] - ay, L = dx * dx + dy * dy; let md = 0, mi = -1;
        for (let i = a + 1; i < b; i++) { const x = p[i][1] * kx, y = p[i][0]; let t = L ? ((x - ax) * dx + (y - ay) * dy) / L : 0; t = t < 0 ? 0 : t > 1 ? 1 : t; const ex = ax + t * dx - x, ey = ay + t * dy - y, d = ex * ex + ey * ey; if (d > md) { md = d; mi = i; } }
        if (mi > 0 && md > 2.25 * 2.25) { keep[mi] = 1; st.push([a, mi], [mi, b]); } } // v469 : 2,25 unités de 1e-5° ≈ 2,5 m (avant 3 × 2e-5° ≈ 6 m) : virages, trottoirs et passages suivis de plus près
      s = e; }
    w[1] = p.filter((_, i) => keep[i]); after += w[1].length; }
  use.clear();
  // ordre géographique (zones de 0,02°) : points voisins → petits écarts → meilleure compression
  const tk = (w) => Math.floor(w[1][0][0] / 2000) * 100000 + Math.floor(w[1][0][1] / 2000); /* v469 : tuile 0,02° inchangée */
  ways.sort((x, y) => tk(x) - tk(y) || x[1][0][0] - y[1][0][0]);
  const sec = encWalk(ways, elev);
  await removeWalk(B, cc).catch(() => {}); // anciennes zones séparées
  console.log(`${cc} : chemins à pied — ${ways.length} tronçons, ${before} → ${after} points, ${elev.length} ascenseurs, section ${(sec.length / 1e6).toFixed(1)} Mo avant compression`);
  return { tiles: ways.length, read: seen, written: 0, bytes: 0, sec, ways, elev }; /* v430 : read pour la garde par type dans geo.mjs */
}
export async function removeWalk(B, cc) {
  const pre = `geo/${cc}/walk/`; const keys = []; let cur;
  do { const l = await B.list({ prefix: pre, cursor: cur, limit: 1000 }); l.objects.forEach((o) => keys.push(o.key)); cur = l.truncated ? l.cursor : null; } while (cur);
  const lots = []; for (let j = 0; j < keys.length; j += 1000) lots.push(keys.slice(j, j + 1000));
  let nx = 0; /* v384 : lots en parallèle */
  await Promise.all([...Array(Math.min(4, lots.length || 1))].map(async () => { while (nx < lots.length) await B.delete(lots[nx++]).catch(() => {}); }));
}

// Section « chemins à pied » du moteur (tronçons [classe, points en unités de 1e-5°], ascenseurs)
export function encWalk(ways, elev) {
  const Wr = () => { let b = new Uint8Array(1 << 20), m = 0; const g = (k) => { if (m + k > b.length) { const nb = new Uint8Array(Math.max(b.length * 2, m + k)); nb.set(b.subarray(0, m)); b = nb; } };
    return { byte(x) { g(1); b[m++] = x; }, put(x) { g(5); x >>>= 0; while (x > 127) { b[m++] = (x & 127) | 128; x >>>= 7; } b[m++] = x; }, zz(x) { this.put((x << 1) ^ (x >> 31)); }, out: () => b.subarray(0, m) }; };
  const Hd = Wr(), Cl = Wr(), Np = Wr(), Co = Wr(), Ev = Wr();
  Hd.put(ways.length); Hd.put(1); let fa = 0, fb = 0; // v469 : 1 = unité des coordonnées (×1e-5°) ; ancien format 2 (×2e-5°) toujours lu par le téléphone
  for (const [c, p] of ways) { Cl.byte(c); Np.put(p.length - 2); Co.zz(p[0][0] - fa); Co.zz(p[0][1] - fb); fa = p[0][0]; fb = p[0][1];
    for (let i = 1; i < p.length; i++) { Co.zz(p[i][0] - p[i - 1][0]); Co.zz(p[i][1] - p[i - 1][1]); } }
  elev.sort((x, y) => x[0] - y[0]); Ev.put(elev.length); { let a = 0, b = 0; for (const [x, y] of elev) { Ev.zz(x - a); Ev.zz(y - b); a = x; b = y; } }
  const parts = [Hd.out(), Cl.out(), Np.out(), Co.out(), Ev.out()], sec = new Uint8Array(parts.reduce((s, x) => s + x.length, 0));
  { let q = 0; for (const x of parts) { sec.set(x, q); q += x.length; } }
  return sec;
}
