// Index de recherche des adresses et lieux (Europe) pour BusDirect, préparé par GitHub Actions et stocké dans R2.
//  - Suisse : répertoire officiel des adresses de bâtiments (swisstopo, données ouvertes, mention de la source)
//  - Autres pays : OpenStreetMap (© contributeurs OpenStreetMap, ODbL) via les extraits Geofabrik et osmium
// Résultat : geo/manifest.json + geo/o/<empreinte>.json (un fichier par début de mot de 3 lettres).
// L'app télécharge seulement le fichier correspondant au mot tapé : recherche instantanée, sans serveur externe.
import { spawn, execFileSync } from 'node:child_process';
import { createWriteStream, existsSync, rmSync, statSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createHash } from 'node:crypto';
import { gzip } from 'node:zlib';
import { open } from 'node:fs/promises';
import { withCfg, getConfig, cleanOrphans } from '../refresh.js';

export const GEOFABRIK = { CH: 'switzerland', LI: 'liechtenstein', DE: 'germany', FR: 'france', IT: 'italy', AT: 'austria', NL: 'netherlands', BE: 'belgium',
  LU: 'luxembourg', ES: 'spain', PT: 'portugal', GB: 'great-britain', IE: 'ireland-and-northern-ireland', DK: 'denmark', SE: 'sweden', NO: 'norway',
  FI: 'finland', PL: 'poland', CZ: 'czech-republic', SK: 'slovakia', HU: 'hungary', SI: 'slovenia', HR: 'croatia', RO: 'romania', BG: 'bulgaria',
  GR: 'greece', EE: 'estonia', LV: 'latvia', LT: 'lithuania', RS: 'serbia', BA: 'bosnia-herzegovina', ME: 'montenegro', MK: 'macedonia', AL: 'albania',
  UA: 'ukraine', MD: 'moldova', IS: 'iceland', MT: 'malta', CY: 'cyprus', XK: 'kosovo', AD: 'andorra', MC: 'monaco' };
const SWISSTOPO_CSV = 'https://data.geo.admin.ch/ch.swisstopo.amtliches-gebaeudeadressverzeichnis/amtliches-gebaeudeadressverzeichnis_ch/amtliches-gebaeudeadressverzeichnis_ch_2056.csv.zip';
const SWISSTOPO_LI = 'https://data.geo.admin.ch/ch.swisstopo.amtliches-gebaeudeadressverzeichnis/amtliches-gebaeudeadressverzeichnis_li/amtliches-gebaeudeadressverzeichnis_li_2056.csv.zip';

// Outil externe lancé sans bloquer : le bouton « Arrêter » peut l'interrompre à tout moment
const KIDS = new Set();
const run = (cmd, args) => new Promise((res, rej) => { const ch = spawn(cmd, args, { stdio: 'inherit' }); KIDS.add(ch);
  ch.on('exit', (c, sig) => { KIDS.delete(ch); c === 0 ? res() : rej(new Error(`${cmd} interrompu (${sig || c})`)); }); ch.on('error', (e) => { KIDS.delete(ch); rej(e); }); });
export const norm = (s) => String(s || '').toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/ß/g, 'ss').replace(/[^a-z0-9]+/g, ' ').trim();
const STOP = new Set('rue de du des la le les chemin che ch avenue av route rte place pl boulevard bd impasse imp allee sentier quai via viale vicolo piazza piazzale della delle dello del di da strada corso weg gasse platz strasse str und et am an der die das den dem im in zum zur auf bei von st ste saint sainte san santa sur sous aux au of the and street road lane ulica calle avenida plaza rua travessa camino carrer'.split(' '));
// Clés des fichiers : début (3 lettres) de chaque mot significatif du nom et de la localité
export const keysOf = (...txt) => { const k = new Set(); for (const w of norm(txt.join(' ')).split(' ')) if (w.length >= 3 && !STOP.has(w) && !/^\d+$/.test(w)) k.add(w.slice(0, 3)); return k; };

// MN95 (LV95) → WGS84, formules approchées de swisstopo (précision ~1 m)
function lv95(E, N) {
  const y = (E - 2600000) / 1e6, x = (N - 1200000) / 1e6;
  const lo = 2.6779094 + 4.728982 * y + 0.791484 * y * x + 0.1306 * y * x * x - 0.0436 * y * y * y;
  const la = 16.9023892 + 3.238272 * x - 0.270978 * y * y - 0.002528 * x * x - 0.0447 * y * y * x - 0.014 * x * x * x;
  return [(la * 100) / 36, (lo * 100) / 36];
}

// Progression du pays en cours (0-100), envoyée à sources.html toutes les 5 s au plus
let PROG = () => {};
import { brotliCompress as brC7, constants as ZC7 } from 'node:zlib';
// tout en Brotli (niveau max) : JSON des adresses, lieux, couleurs, manifestes et index
const gzipA = (b) => new Promise((res, rej) => { const u = typeof b === 'string' ? Buffer.from(b) : b; brC7(u, { params: { [ZC7.BROTLI_PARAM_QUALITY]: 11, [ZC7.BROTLI_PARAM_LGWIN]: 24, [ZC7.BROTLI_PARAM_SIZE_HINT]: u.length } }, (e, x) => (e ? rej(e) : res(x))); });
// Téléchargement rapide : 8 connexions en parallèle sur des morceaux de 32 Mo (si le serveur l'accepte)
export async function download(url, file) {
  const UA = { 'User-Agent': 'BusDirect-indexer (github.com/exodusys/BusDirectV2)' };
  const h = await fetch(url, { method: 'HEAD', headers: UA, redirect: 'follow' }).catch(() => null);
  const size = +(h?.headers.get('content-length') || 0);
  if (h?.ok && size > 64e6 && h.headers.get('accept-ranges') === 'bytes') {
    if (existsSync(file)) rmSync(file);
    const fh = await open(file, 'w'), CH = 32 * 1024 * 1024, parts = Math.ceil(size / CH), base = PROG.base ?? 0, span = PROG.span ?? 30;
    let next = 0, got = 0, lastP = 0;
    try {
      await Promise.all(Array.from({ length: 8 }, async () => { while (next < parts) { const p = next++, a = p * CH, b = Math.min(size, a + CH) - 1;
        for (let t = 0; ; t++) { try {
          const r = await fetch(h.url || url, { headers: { ...UA, Range: `bytes=${a}-${b}` } }); if (r.status !== 206) throw new Error('HTTP ' + r.status);
          let off = a; for await (const c of r.body) { await fh.write(c, 0, c.length, off); off += c.length; got += c.length;
            if (Date.now() - lastP > 3000) { lastP = Date.now(); PROG(base + (got / size) * span, `téléchargement ${Math.round(got / 1e6)} / ${Math.round(size / 1e6)} Mo`); } }
          if (off !== b + 1) throw new Error('morceau incomplet'); break;
        } catch (e) { if (t >= 4) throw e; await new Promise((r) => setTimeout(r, 2000 * (t + 1))); } } } }));
    } finally { await fh.close(); }
    return;
  }
  return downloadOne(url, file);
}
async function downloadOne(url, file) { // jusqu'à 5 essais (coupure réseau : « fetch failed »)
  for (let t = 0; ; t++) { try { return await downloadOnce(url, file); }
    catch (e) { const why = e.cause?.code || e.cause?.message || ''; console.error(`téléchargement ${url} : ${e.message}${why ? ' (' + why + ')' : ''} — essai ${t + 1}/5`);
      if (t >= 4) throw new Error(`téléchargement impossible (${new URL(url).host}) : ${e.message}${why ? ' — ' + why : ''}`); await new Promise((r) => setTimeout(r, 5000 * (t + 1))); } }
}
async function downloadOnce(url, file) {
  if (existsSync(file)) rmSync(file);
  const r = await fetch(url, { headers: { 'User-Agent': 'BusDirect-indexer (github.com/exodusys/BusDirectV2)' } });
  if (!r.ok) throw new Error(url + ' : HTTP ' + r.status);
  const total = +r.headers.get('content-length') || 0, base = PROG.base ?? 0, span = PROG.span ?? 30; let got = 0;
  const counter = new TransformStream({ transform(chunk, ctl) { got += chunk.length; if (total) PROG(base + (got / total) * span, `téléchargement ${Math.round(got / 1e6)} / ${Math.round(total / 1e6)} Mo`); ctl.enqueue(chunk); } });
  await pipeline(Readable.fromWeb(r.body.pipeThrough(counter)), createWriteStream(file));
  console.log(`↓ ${url} (${Math.round(statSync(file).size / 1e6)} Mo)`);
}
const lines = (cmd, args) => { const p = spawn(cmd, args, { stdio: ['ignore', 'pipe', 'inherit'] }); return createInterface({ input: p.stdout, crlfDelay: Infinity }); };

// ---------- Collecte ----------
export const GEO_TYPES = ['places', 'addr', 'poi', 'stops', 'colors', 'shapes', 'pfaedle', 'walk', 'near'], GEO_DEFAULT = ['places', 'addr', 'poi', 'colors'];
let TYPES = new Set(GEO_DEFAULT); // données choisies pour le pays en cours
let colorsB = 0, colorRows = null, shapeSec = null, walkSec = null, shapeRows = null, walkData = null, walkStops = []; // arrêts OSM pour limiter la marche, même si « arrêts » n'est pas coché // sections du moteur // taille du fichier des couleurs (affichée dans la page)
const streets = new Map(); // « rue|localité » → { n, z, c, h: [[numéro, lat, lon]] }
const places = new Map();  // « nom|lat≈|lon≈ » → [nom, détail, lat, lon, poids]
function addAddr(cc, street, num, loc, la, lo, canton = '') {
  if (!street || !Number.isFinite(la) || !Number.isFinite(lo)) return;
  const k = cc + '|' + street + '|' + loc; let s = streets.get(k);
  if (!s) streets.set(k, (s = { n: street, z: loc, c: cc, k: canton, h: [] }));
  s.h.push([String(num || ''), la, lo]);
}
function addPlace(cc, name, detail, la, lo, w, kind = 'p') {
  if (!name || !Number.isFinite(la)) return;
  const k = kind + '|' + name + '|' + la.toFixed(kind === 'p' ? 2 : 4) + '|' + lo.toFixed(kind === 'p' ? 2 : 4);
  const p = places.get(k); if (!p || p[4] < w) places.set(k, [name, detail, la, lo, w, cc, kind]);
}

async function swisstopo(cc, url) {
  const f = `/tmp/geo-${cc}.zip`; PROG.base = 0; PROG.span = 15; await download(url, f);
  PROG(15, 'lecture des adresses officielles');
  let head = null, n = 0; const loc = new Map();
  for await (const line of lines('unzip', ['-p', f])) {
    const c = line.split(';');
    if (!head) { head = Object.fromEntries(c.map((h, i) => [h.trim().toUpperCase().replace(/^﻿/, ''), i])); continue; }
    const E = +c[head.ADR_EASTING], N = +c[head.ADR_NORTHING]; if (!E || !N) continue;
    const [la, lo] = lv95(E, N), zl = c[head.ZIP_LABEL] || '', com = c[head.COM_NAME] || '';
    addAddr(cc, c[head.STN_LABEL], c[head.ADR_NUMBER], zl, la, lo, head.COM_CANTON != null ? (c[head.COM_CANTON] || '').trim() : ''); n++;
    for (const nm of [zl.replace(/^\d{4}\s+/, ''), com]) if (nm) { const a = loc.get(nm) || [0, 0, 0, zl.slice(0, 4)]; a[0] += la; a[1] += lo; a[2]++; loc.set(nm, a); }
  }
  for (const [nm, a] of loc) if (TYPES.has('places')) addPlace(cc, nm, (a[3] ? a[3] + ' · ' : '') + 'localité', a[0] / a[2], a[1] / a[2], 5 + Math.log10(a[2]));
  rmSync(f); console.log(`${cc} : ${n} adresses officielles (swisstopo)`);
}

const PLACE_W = { city: 9, town: 8, village: 7, suburb: 6, quarter: 5, neighbourhood: 5, hamlet: 4, locality: 3 };
// Extrait OSM du pays : téléchargé une seule fois, partagé entre lieux / POI / arrêts / couleurs, supprimé après le pays
async function pbf(cc, f) { if (!existsSync(f)) await download(`https://download.geofabrik.de/europe/${GEOFABRIK[cc]}-latest.osm.pbf`, f); }
const STOP_TAGS = (t) => t.highway === 'bus_stop' || ['platform', 'stop_position', 'station'].includes(t.public_transport) || ['station', 'halt', 'tram_stop'].includes(t.railway) || t.amenity === 'ferry_terminal' || t.aerialway === 'station';
async function osm(cc, withAddr) {
  const f = `/tmp/geo-${cc}.osm.pbf`, g = `/tmp/geo-${cc}-f.osm.pbf`;
  const filters = [];
  if (TYPES.has('places')) filters.push('nwr/place=city,town,village,suburb,quarter,neighbourhood,hamlet,locality');
  if (TYPES.has('stops') || TYPES.has('walk')) filters.push('nwr/highway=bus_stop', 'nwr/public_transport=platform,stop_position,station', 'nwr/railway=station,halt,tram_stop', 'nwr/amenity=ferry_terminal', 'nwr/aerialway=station');
  if (TYPES.has('poi')) filters.push('nwr/amenity', 'nwr/tourism', 'nwr/shop', 'nwr/leisure=park,stadium,sports_centre,swimming_pool', 'nwr/aeroway=aerodrome,terminal', 'nwr/building=train_station,hospital,university,school', 'nwr/historic', 'nwr/office');
  if (withAddr && TYPES.has('addr')) filters.push('nwr/addr:housenumber');
  if (!filters.length) return;
  PROG.base = 20; PROG.span = 30; await pbf(cc, f);
  PROG(52, 'filtrage OpenStreetMap');
  await run('osmium', ['tags-filter', f, ...filters, '-o', g, '--overwrite']);
  PROG(62, 'lecture des lieux, POI et arrêts');
  let na = 0, np = 0, nr = 0;
  for await (let line of lines('osmium', ['export', g, '-f', 'geojsonseq', '-i', 'sparse_file_array,/tmp/geo-nodes', '--overwrite', '-x', 'print_record_separator=false'])) {
    if (line.charCodeAt(0) === 30) line = line.slice(1);
    if (!line) continue;
    let ft; try { ft = JSON.parse(line); } catch { continue; }
    if (++nr % 50000 === 0) PROG(Math.min(84, 62 + Math.log10(nr) * 3), `lecture OpenStreetMap (${nr.toLocaleString('fr-CH')} éléments)`);
    const t = ft.properties || {}, c = centroid(ft.geometry); if (!c) continue;
    const [lo, la] = c;
    if (withAddr && TYPES.has('addr') && t['addr:housenumber'] && (t['addr:street'] || t['addr:place'])) {
      addAddr(cc, t['addr:street'] || t['addr:place'], t['addr:housenumber'], [t['addr:postcode'], t['addr:city'] || t['addr:place'] || ''].filter(Boolean).join(' '), la, lo); na++;
    }
    if (STOP_TAGS(t)) { if (TYPES.has('walk')) walkStops.push([lo, la]); if (TYPES.has('stops') && t.name) { addPlace(cc, t.name, t.railway === 'station' ? 'gare' : t.railway || t.highway || t.public_transport || 'arrêt', la, lo, t.railway === 'station' ? 6 : 3, 's'); np++; } continue; }
    const name = t.name; if (!name) continue;
    if (t.place && PLACE_W[t.place]) { if (TYPES.has('places')) { addPlace(cc, name, [t.place, t['addr:postcode']].filter(Boolean).join(' · '), la, lo, PLACE_W[t.place], 'p'); np++; } continue; }
    if (TYPES.has('poi') && (t.amenity || t.tourism || t.shop || t.leisure || t.aeroway || t.building || t.historic || t.office)) {
      const kind = t.amenity || t.tourism || t.shop || t.leisure || t.aeroway || t.historic || t.office || t.building;
      addPlace(cc, name, [String(kind).replace(/_/g, ' '), t['addr:city'] || ''].filter(Boolean).join(' · '), la, lo, t.aeroway ? 6 : 2, 'o'); np++;
    }
  }
  rmSync(g); console.log(`${cc} : ${na} adresses et ${np} lieux / POI / arrêts (OpenStreetMap)`);
}
// Couleurs des lignes : relations OSM type=route (ref, réseau, exploitant, couleur) — lues en OPL, sans géométrie
async function osmColors(cc) {
  const f = `/tmp/geo-${cc}.osm.pbf`, g = `/tmp/geo-${cc}-r.osm.pbf`;
  PROG.base = 20; PROG.span = 30; await pbf(cc, f);
  PROG(85, 'couleurs des lignes');
  await run('osmium', ['tags-filter', f, 'r/route=bus,trolleybus,tram,subway,train,light_rail,monorail,ferry,funicular,aerialway', '-R', '-o', g, '--overwrite']);
  const dec = (v) => v.replace(/%([0-9a-f]+)%/gi, (_, h) => String.fromCodePoint(parseInt(h, 16)));
  const seen = new Map();
  for await (const line of lines('osmium', ['cat', g, '-f', 'opl'])) {
    const m = / T(\S*)/.exec(line); if (!m) continue;
    const t = {}; for (const kv of m[1].split(',')) { const i = kv.indexOf('='); if (i > 0) t[dec(kv.slice(0, i))] = dec(kv.slice(i + 1)); }
    const col = t.colour || t.color; if (!t.ref || !col) continue;
    const row = [t.ref, t.network || '', t.operator || '', t.route, col, t['colour:text'] || t.text_colour || ''];
    seen.set(row.slice(0, 4).join('|') + '|' + col, row);
  }
  rmSync(g);
  const rows = [...seen.values()];
  const cj = JSON.stringify(rows), cz = await gzipA(cj); colorsB = cz.length;
  colorRows = rows; // rangées dans le moteur (plus de fichier colors.json séparé)
  console.log(`${cc} : ${rows.length} couleurs de lignes (OpenStreetMap)`);
  return rows.length;
}
// Couleurs des lignes de TOUTE l'Europe (bus, tram, métro, train…) : via l'API Overpass (aucune carte OSM téléchargée),
// seules les relations « route » avec une couleur sont gardées → geo/EU/colors.json (un seul petit fichier, lu par tous les téléphones)
async function europeColors(B, prog, prevRows = 0) {
  const seen = new Map(), dec = (v) => v.replace(/%([0-9a-f]+)%/gi, (_, h) => String.fromCodePoint(parseInt(h, 16))), all = Object.keys(GEOFABRIK); let k = 0, failed = 0;
  const queue=[...all]; const worker=async()=>{ while(queue.length){ const cc=queue.shift(); k++; prog(Math.round(k / all.length * 95), `couleurs Europe : ${cc} (${k}/${all.length})`);
    // Overpass API : seulement les étiquettes des lignes ayant une couleur (quelques Ko–Mo par pays), aucune carte téléchargée
    const q = `[out:json][timeout:120];area["ISO3166-1"="${cc === 'UK' ? 'GB' : cc}"][admin_level=2]->.a;rel(area.a)[type=route][route~"^(bus|trolleybus|tram|subway|train|light_rail|monorail|ferry|funicular|aerialway)$"][~"^colou?r$"~"."];out tags;`;
    let okCc = false; for (let essai = 0; essai < 3; essai++) { try {
      const r = await fetch('https://overpass-api.de/api/interpreter', { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'User-Agent': 'BusDirect-indexer' }, body: 'data=' + encodeURIComponent(q) });
      if (!r.ok) throw new Error('HTTP ' + r.status);
      for (const el of (await r.json()).elements || []) { const t = el.tags || {}, col = t.colour || t.color; if (!t.ref || !col) continue;
        const row = [t.ref, t.network || '', t.operator || '', t.route, col, t['colour:text'] || t.text_colour || '', cc]; seen.set(row.slice(0, 4).join('|') + '|' + col + '|' + cc, row); }
      okCc = true; break; } catch (e) { console.error(`couleurs Europe ${cc} (essai ${essai + 1}) : ${e.message}`); await new Promise((r) => setTimeout(r, 5000 * (essai + 1))); } }
    if (!okCc) failed++; } }; await Promise.all([worker(),worker(),worker(),worker()]); /* v364 : 4 pays en parallèle, plus d'attente entre pays */
  const rows = [...seen.values()];
  // v363 : ne jamais publier vide (ou très incomplet) par-dessus les couleurs existantes.
  // Run #493 (2026-12-21 23 h 04) : Overpass n'a rien rendu, colors.json 238 815 octets remplacé par [].
  if (!rows.length || (prevRows > 0 && rows.length < prevRows / 2)) throw new Error(`couleurs Europe incomplètes : ${rows.length} lignes (${failed}/${all.length} pays en échec), ancien fichier conservé`);
  const z = await gzipA(JSON.stringify(rows));
  await B.put('geo/EU/colors.json', z, { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } });
  console.log(`Europe : ${rows.length} couleurs de lignes (OpenStreetMap), ${(z.length / 1e6).toFixed(2)} Mo`);
  return { rows: rows.length, bytes: z.length };
}
function centroid(geo) {
  if (!geo) return null;
  if (geo.type === 'Point') return geo.coordinates;
  let sx = 0, sy = 0, n = 0;
  const walk = (a) => { if (typeof a[0] === 'number') { sx += a[0]; sy += a[1]; n++; } else a.forEach(walk); };
  walk(geo.coordinates); return n ? [sx / n, sy / n] : null;
}

// ---------- Écriture par pays (mise à jour incrémentale : seuls les fichiers modifiés sont envoyés) ----------
// geo/<CC>/manifest.json + geo/<CC>/o/<empreinte>.json ; geo/index.json résume les pays en ligne
// Zones (fichiers par clé) écrites seulement si elles ont changé ; taille compressée gardée dans manifest.json
async function writeTiles(B, pre, tiles) {
  const mo = await B.get(pre + 'manifest.json').catch(() => null); let old = {};
  if (mo) { try { old = JSON.parse(await mo.text()); } catch {} }
  const man = {}, list = [...tiles.entries()]; let i = 0, bytes = 0;
  await Promise.all(Array.from({ length: 48 }, async () => { while (i < list.length) { const [k, v] = list[i++];
    const body = JSON.stringify(v), h = createHash('sha1').update(body).digest('hex').slice(0, 12), o = String(old[k] || '').split(':');
    if (o[0] === h && +o[1]) { man[k] = old[k]; bytes += +o[1]; continue; }
    const z = await gzipA(body); man[k] = h + ':' + z.length; bytes += z.length;
    await B.put(pre + k + '.json', z, { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'public, max-age=86400' } }); } }));
  const gone = Object.keys(old).filter((k) => !man[k]).map((k) => pre + k + '.json');
  for (let j = 0; j < gone.length; j += 1000) await B.delete(gone.slice(j, j + 1000)).catch(() => {});
  await B.put(pre + 'manifest.json', JSON.stringify(man), { httpMetadata: { contentType: 'application/json', cacheControl: 'no-cache' } });
  return { tiles: list.length, bytes };
}
async function removePrefix(B, pre) { const keys = []; let cur;
  do { const l = await B.list({ prefix: pre, cursor: cur, limit: 1000 }); l.objects.forEach((o) => keys.push(o.key)); cur = l.truncated ? l.cursor : null; } while (cur);
  for (let j = 0; j < keys.length; j += 1000) await B.delete(keys.slice(j, j + 1000)).catch(() => {}); }
async function writeCountry(B, cc) {
  const shards = new Map(), raw = { addr: 0, places: 0, poi: 0, stops: 0 }, TY = { p: 'places', o: 'poi', s: 'stops' };
  const push = (k, e) => { let a = shards.get(k); if (!a) shards.set(k, (a = [])); a.push(e); raw[e[0] === 0 ? 'addr' : TY[e[6]] || 'places'] += JSON.stringify(e).length; };
  for (const s of streets.values()) {
    s.h.sort((a, b) => (parseInt(a[0]) || 0) - (parseInt(b[0]) || 0) || a[0].localeCompare(b[0]));
    let la = 0, lo = 0; for (const h of s.h) { la += h[1]; lo += h[2]; } la /= s.h.length; lo /= s.h.length;
    const L = Math.round(la * 1e5), O = Math.round(lo * 1e5);
    const nums = s.h.filter((h) => h[0]).map((h) => h[0].replace(/[|:]/g, '') + ':' + (Math.round(h[1] * 1e5) - L) + ':' + (Math.round(h[2] * 1e5) - O)).join('|');
    const e = [0, s.n, s.z, L / 1e5, O / 1e5, nums];
    for (const k of keysOf(s.n)) push(k, e);
  }
  for (const p of places.values()) { const e = [1, p[0], p[1], +p[2].toFixed(5), +p[3].toFixed(5), Math.round(p[4] * 10) / 10, p[6]]; for (const k of keysOf(p[0])) push(k, e); }
  const pre = `geo/${cc}/o/`, have = new Set(); let cur;
  do { const l = await B.list({ prefix: pre, cursor: cur, limit: 1000 }); l.objects.forEach((o) => have.add(o.key)); cur = l.truncated ? l.cursor : null; } while (cur);
  const man = {}, used = new Set(), jobs = []; let written = 0, bytes = 0, i = 0, gzTot = 0, rawTot = 0; // moteur seul : plus de petits fichiers par lettres (les anciens sont supprimés de R2)
  await Promise.all([...Array(64)].map(async () => {
    while (i < jobs.length) {
      const [k, list] = jobs[i++], body = JSON.stringify(list), h = createHash('sha1').update('br|').update(body).digest('hex').slice(0, 16), key = pre + h + '.json';
      man[k] = h; bytes += body.length;
      if (used.has(key)) continue; used.add(key);
      const gz = await gzipA(body); gzTot += gz.length; rawTot += body.length;
      if (!have.has(key)) { await B.put(key, gz, { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'public, max-age=31536000, immutable' } }); written++; }
      if (i % 200 === 0) PROG(90 + (i / jobs.length) * 9, `écriture ${i} / ${jobs.length} fichiers`);
    }
  }));
  // ---------- Moteur adresses & lieux : UN fichier binaire hyper compressé par pays (tout ce qui est sélectionné) ----------
  // Format v1 : entiers variables, textes sans doublons, positions en entiers (1e-5°) en différences, numéros de maison en écarts au centre de la rue
  const encEng = (SL, PL, colors, shS, wkS) => { let vb = new Uint8Array(1 << 22), vn = 0; const grow = (n) => { if (vn + n > vb.length) { const nb = new Uint8Array(Math.max(vb.length * 2, vn + n)); nb.set(vb.subarray(0, vn)); vb = nb; } };
    const put = (x) => { grow(5); x >>>= 0; while (x > 127) { vb[vn++] = (x & 127) | 128; x >>>= 7; } vb[vn++] = x; }, zz = (x) => put((x << 1) ^ (x >> 31));
    const S = [], SI = new Map(), si = (t) => { t = String(t ?? ''); let i = SI.get(t); if (i == null) { i = S.length; S.push(t); SI.set(t, i); } return i; };
    const E = [];
    for (const s of SL) { let la = 0, lo = 0; for (const h of s.h) { la += h[1]; lo += h[2]; } la /= s.h.length; lo /= s.h.length;
      E.push({ t: 0, n: si(s.n), z: si(s.z), L: Math.round(la * 1e5), O: Math.round(lo * 1e5), h: s.h }); }
    const TC = { p: 1, o: 2, s: 3 };
    for (const p of PL) E.push({ t: TC[p[6]] || 1, n: si(p[0]), z: si(p[1]), L: Math.round(p[2] * 1e5), O: Math.round(p[3] * 1e5), w: Math.round((p[4] || 0) * 10) });
    E.sort((a, b) => a.L - b.L || a.O - b.O);
    const enc = new TextEncoder(); put(1); put(S.length); for (const t of S) { const b = enc.encode(t); put(b.length); grow(b.length); vb.set(b, vn); vn += b.length; }
    put(E.length); let pL = 0, pO = 0;
    for (const e of E) { put(e.t); put(e.n); put(e.z); zz(e.L - pL); zz(e.O - pO); pL = e.L; pO = e.O;
      if (e.t === 0) { const hs = e.h.filter((h) => h[0]); put(hs.length);
        for (const h of hs) { const m = /^(\d+)(.*)$/.exec(h[0]); if (m) { put(+m[1] + 1); put(m[2] ? si(m[2]) + 1 : 0); } else { put(0); put(si(h[0])); }
          zz(Math.round(h[1] * 1e5) - e.L); zz(Math.round(h[2] * 1e5) - e.O); } }
      else put(e.w); }
    { const cb = new TextEncoder().encode(JSON.stringify(colors || [])); put(cb.length); grow(cb.length); vb.set(cb, vn); vn += cb.length; } // couleurs des lignes (OSM) dans le moteur
    const secOff = {}; for (const [nm, sec] of [['sh', shS], ['walk', wkS]]) { const b = sec || new Uint8Array(0); put(b.length); grow(b.length); secOff[nm] = [vn, b.length]; vb.set(b, vn); vn += b.length; } // tracés des lignes, puis chemins à pied
    // les suffixes de numéros (« a », « bis »…) ajoutés après l'écriture de la table : on la réécrit en tête
    const body = vb.slice(0, vn), head = (() => { let hb = [], x; const p2 = (v) => { v >>>= 0; while (v > 127) { hb.push((v & 127) | 128); v >>>= 7; } hb.push(v); };
      p2(1); p2(S.length); for (const t of S) { const b = enc.encode(t); p2(b.length); for (const x of b) hb.push(x); } return Uint8Array.from(hb); })();
    // corps sans l'ancienne table : on saute version + table initiale
    let q = 0; const get = () => { let x = 0, s2 = 0, b; do { b = body[q++]; x |= (b & 127) << s2; s2 += 7; } while (b & 128); return x >>> 0; };
    get(); const n0 = get(); for (let i = 0; i < n0; i++) { const l = get(); q += l; }
    const all = new Uint8Array(head.length + body.length - q); all.set(head, 0); all.set(body.subarray(q), head.length);
    const off = {}; for (const k in secOff) if (secOff[k][1]) off[k] = [secOff[k][0] - q + head.length, secOff[k][1]]; // position des sections dans le fichier décompressé
    return { all, off, n: E.length }; };
  // ---------- Moteur adresses & lieux découpé par région ----------
  // • fichier de base du pays : villes, quartiers, lieux + couleurs des lignes (petit, téléchargé par tous)
  // • un fichier par région (cases de 0,5° ≈ 50 km) : rues et numéros, POI, arrêts, tracés des lignes, chemins à pied
  const { encShapes } = await import('./osrm.mjs'), { encWalk } = await import('./walk.mjs');
  const { brotliCompress, constants: ZC } = await import('node:zlib');
  const br11 = (u) => new Promise((ok, ko) => brotliCompress(u, { params: { [ZC.BROTLI_PARAM_QUALITY]: 11, [ZC.BROTLI_PARAM_LGWIN]: 24, [ZC.BROTLI_PARAM_SIZE_HINT]: u.length } }, (e, b) => (e ? ko(e) : ok(b))));
  // Sections main / tracés OSM (sh) / marche (walk) en membres Brotli 11 séparés, concaténés :
  // le téléphone télécharge par Range uniquement la section voulue (off = positions compressées).
  const putEng = async (e) => { const all = e.all, off0 = e.off || {};
    const vlen = (n) => { let l = 1; while (n > 127) { n >>>= 7; l++; } return l; };
    const first = Math.min(...['sh', 'walk'].filter((k) => off0[k]).map((k) => off0[k][0] - vlen(off0[k][1])), all.length);
    const parts = [['main', all.subarray(0, first)]];
    const bufs = [], off = {}; let pos = 0;
    for (const [k, u] of parts) { const b = await br11(u); off[k] = [pos, b.length]; bufs.push(b); pos += b.length; }
    if (e.shParts) { const start = pos, comp = [];
      for (const u of e.shParts.segs) comp.push(await br11(u));
      const iw = []; const put = (x) => { x >>>= 0; while (x > 127) { iw.push((x & 127) | 128); x >>>= 7; } iw.push(x); };
      put(comp.length); let ph = 0; e.shParts.hashes.forEach((h, i) => { put(h - ph); ph = h; put(comp[i].length); });
      const ib = await br11(Uint8Array.from(iw)); off.shi = [pos, ib.length]; bufs.push(ib); pos += ib.length;
      for (const b of comp) { bufs.push(b); pos += b.length; }
      off.sh = [start, pos - start]; }
    if (e.walkParts) { const start = pos, comp = [];
      for (const u of e.walkParts.segs) comp.push(await br11(u));
      const iw = []; const put = (x) => { x >>>= 0; while (x > 127) { iw.push((x & 127) | 128); x >>>= 7; } iw.push(x); };
      put(comp.length); let pk = 0; e.walkParts.keys.forEach((k, i) => { put(k - pk); pk = k; put(comp[i].length); });
      const ib = await br11(Uint8Array.from(iw)); off.walki = [pos, ib.length]; bufs.push(ib); pos += ib.length;
      for (const b of comp) { bufs.push(b); pos += b.length; }
      off.walk = [start, pos - start]; }
    const gz = Buffer.concat(bufs);
    const h = createHash('sha1').update(gz).digest('hex').slice(0, 16), k = `${pre}${h}.bin`; used.add(k); // empreinte du fichier complet : tracés et marche compris, sinon un changement de section seule réutiliserait l'ancien fichier
    if (!have.has(k)) await B.put(k, gz, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'public, max-age=31536000, immutable' } });
    return { h, b: gz.length, off }; };
  const RG = 2, rkOf = (la, lo) => Math.floor(la * RG) + '_' + Math.floor(lo * RG);
  const PL = [...places.values()], base = encEng([], PL.filter((p) => (p[6] || 'p') === 'p'), colorRows, null, null), bp = await putEng(base);
  const RGN = new Map(), rg = (k) => RGN.get(k) || RGN.set(k, { s: [], p: [], sh: [], w: [], e: [] }).get(k);
  for (const s of streets.values()) { let la = 0, lo = 0; for (const h of s.h) { la += h[1]; lo += h[2]; } rg(rkOf(la / s.h.length, lo / s.h.length)).s.push(s); }
  for (const p of PL) if ((p[6] || 'p') !== 'p') rg(rkOf(p[2], p[3])).p.push(p);
  for (const r of shapeRows || []) rg(rkOf(r[1][1], r[1][0])).sh.push(r);
  if (walkData) { for (const w of walkData.ways) { const ks = new Set(); for (const [a, b] of w[1]) ks.add(rkOf(a / 5e4, b / 5e4)); for (const k of ks) rg(k).w.push(w); } // tronçon à cheval : dans les deux régions
    for (const e of walkData.elev || []) rg(rkOf(e[0] / 5e4, e[1] / 5e4)).e.push(e); }
  const reg = {}; let total = bp.b, nAll = base.n, ri = 0;
  for (const [k, x] of [...RGN].sort()) { PROG(92 + (ri++ / RGN.size) * 6, `moteur : région ${ri} / ${RGN.size}`);
    const e = encEng(x.s, x.p, [], null, null); if (x.sh.length) e.shParts = encShapes(x.sh);
    if (x.w.length) { const tiles = new Map(); // marche par tuile 0,02° : correspondance = tuiles autour des deux arrêts seulement
      for (const w of x.w) { const ks = new Set(); for (const [a, b] of w[1]) ks.add(Math.floor(a / 1000) * 100000 + Math.floor(b / 1000)); for (const k of ks) { let t = tiles.get(k); if (!t) tiles.set(k, t = { w: [], e: [] }); t.w.push(w); } }
      for (const ev of x.e) { const k = Math.floor(ev[0] / 1000) * 100000 + Math.floor(ev[1] / 1000); let t = tiles.get(k); if (!t) tiles.set(k, t = { w: [], e: [] }); t.e.push(ev); }
      const ks = [...tiles.keys()].sort((a, b) => a - b);
      e.walkParts = { keys: ks, segs: ks.map((k) => encWalk(tiles.get(k).w, tiles.get(k).e)) }; }
    const r = await putEng(e);
    reg[k] = { h: r.h, b: r.b, off: r.off }; total += r.b; nAll += e.n; }
  const hE = createHash('sha1').update(bp.h + '|' + Object.entries(reg).map(([k, v]) => k + ':' + v.h).join(',')).digest('hex').slice(0, 16);
  let hist = [], oldAt = null; try { const mo = await B.get(`geo/${cc}/manifest.json`); if (mo) { const { gunzipSync } = await import('node:zlib'); let u = new Uint8Array(await mo.arrayBuffer()); if (u[0] === 0x1f && u[1] === 0x8b) u = gunzipSync(u); const om = JSON.parse(new TextDecoder().decode(u)); hist = om.engine?.hist || []; if (om.engine?.hv === hE) oldAt = om.engine.at; } } catch {}
  const how = process.env.GITHUB_EVENT_NAME === 'schedule' ? 'auto' : 'manuel';
  if (!oldAt) hist = [...hist, { at: Date.now(), how, h: hE, b: total }].slice(-30); // nouvelle version publiée
  const geoEng = { h: bp.h, off: bp.off, hv: hE, rg: RG, reg, b: total, n: nAll, at: oldAt || Date.now(), how: oldAt ? (hist.at(-1)?.how || how) : how, hist };
  console.log(`${cc} : moteur adresses & lieux — base ${(bp.b / 1e6).toFixed(2)} Mo + ${RGN.size} régions, ${(total / 1e6).toFixed(1)} Mo en tout (plus grosse région ${(Math.max(0, ...Object.values(reg).map((v) => v.b)) / 1e6).toFixed(2)} Mo)`);
  await B.put(`geo/${cc}/manifest.json`, await gzipA(JSON.stringify({ at: new Date().toISOString(), shards: man, engine: geoEng })), { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } });
  const gone = [...have].filter((k) => !used.has(k));
  for (let j = 0; j < gone.length; j += 1000) await B.delete(gone.slice(j, j + 1000));
  const cnt = { p: 0, o: 0, s: 0 }; for (const p of places.values()) cnt[p[6]]++;
  // adresse de ma position : rues regroupées par zones de 0,05° (≈ 5 km), avec leurs numéros
  let nearB = 0, nearN = 0;
  if (false) { const tiles = new Map(); // « adresse de ma position » : lue directement dans le moteur
    for (const s of streets.values()) { if (!s.h.length) continue;
      let la = 0, lo = 0; for (const h of s.h) { la += h[1]; lo += h[2]; } la /= s.h.length; lo /= s.h.length;
      const L = Math.round(la * 1e5), O = Math.round(lo * 1e5);
      const nums = s.h.map((h) => (h[0] || '').replace(/[|:]/g, '') + ':' + (Math.round(h[1] * 1e5) - L) + ':' + (Math.round(h[2] * 1e5) - O)).join('|');
      const k = Math.floor(la * 20) + '_' + Math.floor(lo * 20); let a = tiles.get(k); if (!a) tiles.set(k, (a = [])); a.push([s.n, s.z, L / 1e5, O / 1e5, nums, s.k || '']); }
    const w = await writeTiles(B, `geo/${cc}/near/`, tiles); nearB = w.bytes; nearN = w.tiles;
  }
  // fin du processus : on ne garde que le moteur (et le manifest) → anciens fichiers séparés supprimés
  await removePrefix(B, `geo/${cc}/near/`).catch(() => {}); await B.delete([`geo/${cc}/colors.json`]).catch(() => {});
  const ratio = rawTot ? gzTot / rawTot : 0.3, sizes = {}; for (const t of Object.keys(raw)) if (raw[t]) sizes[t] = Math.round(raw[t] * ratio);
  if (nearB) sizes.near = nearB;
  const r = { at: new Date().toISOString(), sizes, near: TYPES.has('near') && streets.size ? 1 : 0, eng: geoEng ? geoEng.b : 0, streets: streets.size, places: cnt.p, poi: cnt.o, stops: cnt.s, types: [...TYPES], files: shards.size, bytes, written, removed: gone.length };
  console.log(`${cc} : ${r.streets} rues, ${r.places} lieux, ${r.files} fichiers (${written} écrits, ${gone.length} supprimés)`);
  streets.clear(); places.clear();
  return r;
}
async function removeCountry(B, cc) {
  let cur, n = 0;
  do { const l = await B.list({ prefix: `geo/${cc}/`, cursor: cur, limit: 1000 }); if (l.objects.length) { await B.delete(l.objects.map((o) => o.key)); n += l.objects.length; } cur = l.truncated ? l.cursor : null; } while (cur);
  console.log(`${cc} : retiré (${n} fichiers supprimés)`);
}

let currentB = null;
export async function main(B) {
  currentB = B;
  // Pays choisis dans sources.html (onglet « Adresses & lieux ») ; sinon ceux des sources GTFS installées.
  // Une demande peut viser certains pays seulement (bouton « Préparer » d'un pays).
  const env = withCfg({ BUCKET: B });
  await env.CFG.put('geo_stop', 'false'); // un arrêt demandé avant le démarrage ne bloque pas cette exécution
  const cfg = JSON.parse((await env.CFG.get('geo')) || '{}'), job = JSON.parse((await env.CFG.get('geo_job')) || '{}');
  // lancement automatique (planifié chaque lundi par GitHub) : seulement si la fréquence choisie est atteinte (Sources → Adresses & lieux)
  if (process.env.GITHUB_EVENT_NAME === 'schedule') { const A = cfg.auto ?? 7; const last = +(await env.CFG.get('geo_last').catch(() => 0)) || 0;
    if (!A || Date.now() - last < (A - 0.5) * 864e5) { console.log(A ? `mise à jour automatique : pas encore due (tous les ${A} jours)` : 'mise à jour manuelle : rien d’automatique'); return; } }
  await env.CFG.put('geo_last', String(Date.now())).catch(() => {});
  await env.CFG.put('geo_job', '{}');
  const fromFeeds = (await getConfig(env)).map((f) => String(f.country || '').toUpperCase());
  const wanted = [...new Set([...(cfg.countries ? cfg.countries : fromFeeds), ...(cfg.europeColors ? ['EU'] : [])])].filter((c) => GEOFABRIK[c] || c === 'EU'); /* EU : couleurs des lignes de toute l'Europe */
  const list = (job.only ? job.only.filter((c) => wanted.includes(c)) : wanted);
  const idxObj = await B.get('geo/index.json'), index = idxObj ? await idxObj.json() : { countries: {} };
  const st = { running: true, startedAt: new Date().toISOString(), countries: list, done: [], errors: {} };
  const status = async (step, cc) => { st.step = step; st.current = cc || null; st.beat = new Date().toISOString(); await env.CFG.put('geo_status', JSON.stringify(st)).catch(() => {}); };
  let lastP = 0;
  // Bouton « Arrêter » ou « Retirer » : on interrompt tout de suite, même au milieu d'un pays
  const watch = setInterval(async () => {
    if (JSON.parse((await env.CFG.get('geo_stop').catch(() => 'false')) || 'false') !== true) return;
    clearInterval(watch); console.log('Arrêt demandé : interruption immédiate');
    for (const ch of KIDS) try { ch.kill('SIGKILL'); } catch {}
    try { execFileSync('bash', ['-c', 'docker rm -f $(docker ps -aq --filter name=osrm-) $(docker ps -aq --filter name=pfaedle-) >/dev/null 2>&1 || true; pkill osmium || true']); } catch {}
    st.running = false; st.step = 'arrêté'; st.endedAt = new Date().toISOString();
    await env.CFG.put('geo_status', JSON.stringify(st)).catch(() => {}); await env.CFG.put('geo_stop', 'false').catch(() => {});
    process.exit(0);
  }, 4000); watch.unref?.();
  PROG = (pct, what) => { st.cpct = Math.round(pct); st.cstep = what; if (Date.now() - lastP > 5000) { lastP = Date.now(); st.beat = new Date().toISOString(); env.CFG.put('geo_status', JSON.stringify(st)).catch(() => {}); } };
  // Pays décochés : retirés de R2
  for (const cc of Object.keys(index.countries)) if (!wanted.includes(cc)) { await status(`${cc} : suppression`, cc); await removeCountry(B, cc); delete index.countries[cc]; }
  console.log('Pays à préparer : ' + (list.join(', ') || 'aucun'));
  for (const cc of list) {
    if (JSON.parse((await env.CFG.get('geo_stop')) || 'false')) { await status('arrêté'); break; }
    st.cpct = 0; st.cstep = 'démarrage';
    await status(`${cc} : préparation (${st.done.length + 1}/${list.length})`, cc);
    TYPES = new Set((cfg.types && cfg.types[cc]) || GEO_DEFAULT);
    if (cc === 'EU') { try { const n = await europeColors(B, (p, w) => PROG(p, w), index.countries.EU?.colors || 0); index.countries.EU = { at: new Date().toISOString(), colors: n.rows, sizes: { colors: n.bytes }, types: ['colors'] };
        await B.put('geo/index.json', await gzipA(JSON.stringify(index)), { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } }); st.done.push(cc); st.cpct = 100; }
      catch (e) { console.error('EU couleurs : ' + e.message); st.errors[cc] = 'couleurs Europe : ' + e.message; } continue; }
    // pfaedle seul coché (aucun type du moteur adresses & lieux) : on ne régénère que les tracés.
    // Le moteur existant, ses fichiers et leurs tailles restent intacts dans R2 — sinon cocher
    // pfaedle seul écrasait adresses, lieux, POI et couleurs par un moteur vide (incident 2026-12-18 23 h 12).
    if (![...TYPES].some((t) => t !== 'pfaedle')) {
      const prev = index.countries[cc] || {};
      try {
        if (TYPES.has('pfaedle')) {
          const { buildPfaedle } = await import('./pfaedle.mjs');
          const feeds = (await getConfig(env)).filter((f) => f.kind === 'static' && String(f.country || '').toUpperCase() === cc);
          await pbf(cc, `/tmp/geo-${cc}.osm.pbf`);
          const pf = await buildPfaedle(B, feeds, cc, `/tmp/geo-${cc}.osm.pbf`, (p, w) => PROG(p, w));
          index.countries[cc] = { ...prev, at: new Date().toISOString(),
            types: [...new Set([...(prev.types || []), 'pfaedle'])],
            sizes: { ...(prev.sizes || {}), ...(pf?.bytes ? { pfaedle: pf.bytes } : {}) } };
        } else if (index.countries[cc]) { /* rien de coché : on ne touche à rien */ }
        await B.put('geo/index.json', await gzipA(JSON.stringify(index)), { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } });
        st.done.push(cc); st.cpct = 100;
      } catch (e) { console.error(`${cc} pfaedle : ${e.message}`); st.errors[cc] = 'pfaedle : ' + e.message; }
      if (existsSync(`/tmp/geo-${cc}.osm.pbf`)) rmSync(`/tmp/geo-${cc}.osm.pbf`);
      continue;
    }
    try {
      walkStops = []; // arrêts du pays en cours, collectés par osm()
      if (cc === 'CH' || cc === 'LI') { if (TYPES.has('addr')) await swisstopo(cc, cc === 'CH' ? SWISSTOPO_CSV : SWISSTOPO_LI); await osm(cc, false); }
      else await osm(cc, true);
      let colors = 0; colorsB = 0; colorRows = null; shapeSec = null; walkSec = null; shapeRows = null; walkData = null;
      if (TYPES.has('colors')) colors = await osmColors(cc);
      // tracés des lignes (OSRM) et chemins à pied (osmium) calculés EN MÊME TEMPS (indépendants, tous les cœurs utilisés)
      let shapes = null, walk = null;
      // Carte OSM téléchargée AVANT tracés/marche/pfaedle : sinon, quand seuls pfaedle + marche
      // sont cochés, osm() ne télécharge rien et la marche échouait sur « carte absente » (run #468,
      // 2026-12-20 : types [pfaedle, walk], walk 0, moteur vide).
      if (TYPES.has('walk') || TYPES.has('shapes') || TYPES.has('pfaedle')) await pbf(cc, `/tmp/geo-${cc}.osm.pbf`);
      const shapesP = (async () => { if (TYPES.has('shapes')) { // tracés des lignes qui suivent la route / les voies (OSRM)
        await status(`${cc} : tracés des lignes et chemins à pied`, cc);
        const { buildShapes } = await import('./osrm.mjs');
        const feeds = (await getConfig(env)).filter((f) => f.kind === 'static' && String(f.country || '').toUpperCase() === cc);
        try { shapes = await buildShapes(B, feeds, cc, (p, w) => PROG(p, w), existsSync(`/tmp/geo-${cc}.osm.pbf`) ? `/tmp/geo-${cc}.osm.pbf` : ''); shapeSec = shapes?.sec || null; shapeRows = shapes?.rows || null; }
        catch (e) { console.error(`${cc} tracés : ${e.message}`); st.errors[cc] = 'tracés : ' + e.message; }
      } else { const ks = [`geo/${cc}/sh/manifest.json`]; for (let x = 0; x < 256; x++) ks.push(`geo/${cc}/sh/${x.toString(16).padStart(2, '0')}.json`); await B.delete(ks).catch(() => {}); } })();
      const walkP = (async () => { const W = await import('./walk.mjs');
        if (TYPES.has('walk')) {
          const stopsP = shapesP.then(() => { const s = [...walkStops]; for (const p of places.values()) if (p[6] === 's') s.push([p[3], p[2]]); if (shapes?.stops) for (const x of shapes.stops) s.push(x); return s; });
          try { walk = await W.buildWalk(B, cc, `/tmp/geo-${cc}.osm.pbf`, (p, w) => PROG(p, w), stopsP); walkSec = walk?.sec || null; walkData = walk ? { ways: walk.ways, elev: walk.elev } : null; }
          catch (e) { console.error(`${cc} chemins à pied : ${e.message}`); st.errors[cc] = 'chemins à pied : ' + e.message; } }
        else await W.removeWalk(B, cc).catch(() => {}); })();
      let pfaedle = null;
      if (TYPES.has('pfaedle')) { try { const { buildPfaedle } = await import('./pfaedle.mjs');
        const feeds = (await getConfig(env)).filter((f) => f.kind === 'static' && String(f.country || '').toUpperCase() === cc);
        await pbf(cc, `/tmp/geo-${cc}.osm.pbf`); // carte OSM téléchargée même si pfaedle est le seul type coché
        pfaedle = await buildPfaedle(B, feeds, cc, `/tmp/geo-${cc}.osm.pbf`, (p, w) => PROG(p, w)); }
        catch (e) { console.error(`${cc} pfaedle : ${e.message}`); st.errors[cc] = 'pfaedle : ' + e.message; } }
      else await removePrefix(B, `geo/${cc}/pfaedle/`).catch(() => {}); // case décochée : tracés pfaedle retirés de R2
      await Promise.all([shapesP, walkP]);
      if (existsSync(`/tmp/geo-${cc}.osm.pbf`)) rmSync(`/tmp/geo-${cc}.osm.pbf`);
      PROG(90, 'écriture des fichiers de recherche'); await status(`${cc} : écriture des fichiers de recherche`, cc);
      const wc = await writeCountry(B, cc); index.countries[cc] = { ...wc, colors, shapes: shapes?.segs || 0, walk: walk?.tiles || 0, sizes: { ...(wc.sizes || {}), ...(colorsB ? { colors: colorsB } : {}), ...(shapes?.bytes ? { shapes: shapes.bytes } : {}), ...(pfaedle?.bytes ? { pfaedle: pfaedle.bytes } : (TYPES.has('pfaedle') && index.countries[cc]?.sizes?.pfaedle ? { pfaedle: index.countries[cc].sizes.pfaedle } : {})), ...(walk?.bytes ? { walk: walk.bytes } : {}) }, source: (cc === 'CH' || cc === 'LI') && TYPES.has('addr') ? 'swisstopo + OpenStreetMap' : 'OpenStreetMap' };
      await B.put('geo/index.json', await gzipA(JSON.stringify(index)), { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } });
      st.done.push(cc); st.cpct = 100;
    } catch (e) { const why = e.cause?.code || e.cause?.message || ''; const msg = (st.cstep ? st.cstep + ' : ' : '') + e.message + (why ? ' (' + why + ')' : ''); console.error(`${cc} : ${msg}`, e); st.errors[cc] = msg; streets.clear(); places.clear(); if (existsSync(`/tmp/geo-${cc}.osm.pbf`)) rmSync(`/tmp/geo-${cc}.osm.pbf`); }
  }
  await B.put('geo/index.json', await gzipA(JSON.stringify(index)), { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } });
  await cleanOrphans(env, console.log).catch((e) => console.warn('Nettoyage R2 : ' + e.message));
  if (st.done?.length) await env.CFG.put('pub_pending', '1').catch(() => {}); /* v335 : idem adresses & lieux */
  st.running = false; st.endedAt = new Date().toISOString(); await status('terminé');
  await env.CFG.put('geo_stop', 'false');
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { r2Buckets } = await import('./r2.mjs');
  main(await r2Buckets()).catch((e) => { console.error(e); process.exit(1); });
}
export const _test = { addAddr, addPlace, writeCountry, lv95 };
