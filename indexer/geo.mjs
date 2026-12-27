// Index de recherche des adresses et lieux (Europe) pour BusDirect, préparé par GitHub Actions et stocké dans R2.
//  - Suisse : répertoire officiel des adresses de bâtiments (swisstopo, données ouvertes, mention de la source)
//  - Autres pays : OpenStreetMap (© contributeurs OpenStreetMap, ODbL) via les extraits Geofabrik et osmium
// Résultat : geo/manifest.json + geo/o/<empreinte>.json (un fichier par début de mot de 3 lettres).
// L'app télécharge seulement le fichier correspondant au mot tapé : recherche instantanée, sans serveur externe.
import { spawn, execFileSync } from 'node:child_process';
import { createWriteStream, existsSync, renameSync, rmSync, statSync, appendFileSync } from 'node:fs'; /* v505 : appendFileSync, sorties du job plan */ /* v429 : renameSync, téléchargement atomique */
import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createHash } from 'node:crypto';
import { open } from 'node:fs/promises';
import { withCfg, getConfig, cleanOrphans, deleteKeys } from '../refresh.js'; /* v384 */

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
const keysMemo = new Map(); /* v502 : noms de rues/lieux répétés des milliers de fois, normalisation NFD mémoïsée */
export const keysOf = (...txt) => { const key = txt.join(' '); let k = keysMemo.get(key); if (k) return k;
  k = new Set(); for (const w of norm(key).split(' ')) if (w.length >= 3 && !STOP.has(w) && !/^\d+$/.test(w)) k.add(w.slice(0, 3));
  if (keysMemo.size > 200000) keysMemo.clear(); keysMemo.set(key, k); return k; };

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
/* v384 : Brotli 11 borné à 8 compressions simultanées (file à curseur) pour tout
   le job geo — régions, tronçons, packs et manifestes partagent le même pool au
   lieu de s'empiler sans limite dans la file libuv (UV_THREADPOOL_SIZE=16). */
const brSem = (() => { let busy = 0, head = 0; const q = [];
  return { slot: () => (busy < 6 ? (busy++, Promise.resolve()) : new Promise((r) => q.push(r))), /* v505 : 6 flux Brotli 11 (accumulations v490 supprimées, écriture en fin de pays) ; v490 : 4 */
    free: () => { if (head < q.length) { const r = q[head++]; if (head > 1024 && head * 2 > q.length) { q.splice(0, head); head = 0; } r(); } else busy--; } }; })();
const gzipA = async (b) => { const u = typeof b === 'string' ? Buffer.from(b) : b; await brSem.slot();
  try { return await new Promise((res, rej) => brC7(u, { params: { [ZC7.BROTLI_PARAM_QUALITY]: 11, [ZC7.BROTLI_PARAM_LGWIN]: 24, [ZC7.BROTLI_PARAM_SIZE_HINT]: u.length } }, (e, x) => (e ? rej(e) : res(x)))); }
  finally { brSem.free(); } };
/* v384 : délai d'inactivité des téléchargements (60 s sans données = reprise/échec,
   jamais d'attente jusqu'au timeout du job) */
/* v502 : compressions en parallèle borné. Avant, putEng attendait chaque
   tronçon/tuile/bloc un par un (await dans la boucle) : un seul flux Brotli 11
   travaillait alors que le pool en autorise 4 — sur 95 000 tronçons suisses,
   c'était le poste dominant de l'écriture. Ordre et octets identiques. */
const parBr = async (items, fn) => { const out = new Array(items.length); let i = 0;
  await Promise.all([...Array(Math.min(8, items.length || 1))].map(async () => { while (i < items.length) { const j = i++; out[j] = await fn(items[j], j); } }));
  return out; };
const stall = (ms = 60000) => { const ac = new AbortController(); let t = null;
  const arm = () => { clearTimeout(t); t = setTimeout(() => ac.abort(new Error('délai dépassé : ' + Math.round(ms / 1000) + ' s sans données')), ms); };
  arm(); return { signal: ac.signal, arm, stop: () => clearTimeout(t) }; };
/* v429 : téléchargement atomique + reprise. Le fichier n'apparaît sous son nom final
   qu'une fois complet (écrit en .part puis renommé) : un échec réseau (capture
   24.12 03 h 45, Geofabrik ECONNREFUSED) ne laisse plus un extrait tronqué que
   pbf() prenait ensuite pour bon (existsSync) et qui produisait un moteur quasi
   vide écrasant l'ancien. 3 essais espacés (15 s, 30 s) en plus des réessais par
   morceau ; taille finale vérifiée contre l'en-tête quand elle est connue. */
/* v483 : Geofabrik peut refuser la connexion (ECONNREFUSED, capture Andorre
   25.12 08 h 22) plus longtemps que les 3 essais v429 (15 s, 30 s). On réessaie
   donc plus longtemps avec jitter, puis on bascule sur le miroir OSM France
   quand il publie le pays (vérifié par HEAD le 25.12.2026 : CH DE FR IT AT NL
   BE LU ES PT DK SE NO FI PL SK AD MC ; les autres pays restent Geofabrik seul
   avec les réessais longs). Le miroir n'est jamais utilisé en premier : ses
   extraits peuvent être plus anciens (Andorre 19.12) ou plus gros. Un fichier
   .osm.pbf est validé (en-tête OSMHeader) avant renommage : une page HTML
   d'erreur en HTTP 200 ne passe plus pour un extrait. */
/* v484 : l'Irlande manquait au miroir (capture 25.12 08 h 47, ECONNREFUSED sans
   repli) et son slug miroir diffère : « ireland » (200 vérifié), pas
   « ireland-and-northern-ireland » (404). CZ/LV/LT et les autres absents du
   miroir restent Geofabrik seul (404 vérifiés le 25.12). */
export const OSMFR = { CH:'switzerland', DE:'germany', FR:'france', IT:'italy', AT:'austria', NL:'netherlands', BE:'belgium', LU:'luxembourg',
  ES:'spain', PT:'portugal', DK:'denmark', SE:'sweden', NO:'norway', FI:'finland', PL:'poland', SK:'slovakia', AD:'andorra', MC:'monaco', IE:'ireland' };
export function pbfUrls(cc) { const urls = [`https://download.geofabrik.de/europe/${GEOFABRIK[cc]}-latest.osm.pbf`];
  if (OSMFR[cc]) urls.push(`https://download.openstreetmap.fr/extracts/europe/${OSMFR[cc]}.osm.pbf`); return urls; }
/* v484 : un hôte qui refuse la connexion (ECONNREFUSED) le refuse pour tous les
   pays du run : on le marque en panne 30 min et les pays suivants passent
   directement au miroir, au lieu de perdre 15+30+60 s par pays en série
   (run geo très long du 25.12 au matin). Sans miroir, les réessais longs
   restent, mais un seul essai rapide d'abord si l'hôte vient de refuser. */
const hostDown = new Map();
export const isFatal = (e) => !!e?.fatal; /* v507 : plus aucune erreur fatale Geofabrik (voir download) */
const connRefused = (e) => ['ECONNREFUSED','ENOTFOUND','EAI_AGAIN','ETIMEDOUT','ECONNRESET'].includes(e?.cause?.code) || /ECONNREFUSED|fetch failed/i.test(e?.message || '');
async function validPbf(part) { const fh = await open(part, 'r'); try { const b = Buffer.alloc(64); const { bytesRead } = await fh.read(b, 0, 64, 0);
  return b.subarray(0, bytesRead).includes('OSMHeader'); } finally { await fh.close(); } }
export async function download(url, file, opts = {}) {
  const urls = Array.isArray(url) ? url : [url], part = file + '.part';
  const delays = opts.delays || [15000, 30000, 60000, 120000, 180000];
  let last = null;
  for (let u = 0; u < urls.length; u++) {
    const host = new URL(urls[u]).host;
    if (u < urls.length - 1 && (hostDown.get(host) || 0) > Date.now()) { console.error(`source ${host} en panne connue, miroir direct`); continue; } /* v484 */
    const tries = u < urls.length - 1 ? 4 : delays.length + 1; /* source principale : 4 essais puis miroir ; dernière source : réessais longs */
    for (let t = 0; t < tries; t++) { try { await downloadTry(urls[u], part, opts.quiet);
        if (file.endsWith('.osm.pbf') && !await validPbf(part)) throw new Error('fichier reçu sans en-tête OSMHeader (pas un extrait PBF)');
        renameSync(part, file); if (u) console.log(`↓ ${file} via miroir ${new URL(urls[u]).host}`); return; }
      catch (e) { last = e; rmSync(part, { force: true }); const why = e.cause?.code || e.cause?.message || '';
        console.error(`téléchargement ${urls[u]} : ${e.message}${why ? ' (' + why + ')' : ''} — essai ${t + 1}/${tries}${u ? ' (miroir)' : ''}`);
        /* v507 (Chris 27.12, run #657 : SE+LT refusés, geo-final et publication
           bloqués) : un refus Geofabrik n'arrête plus ni le run ni la publication.
           Hôte marqué en panne 30 min, bascule miroir OSM France si le pays y est
           (SE oui), sinon réessais longs puis erreur de CE pays seul : son ancien
           moteur est conservé, les autres pays continuent et la publication suit. */
        if (connRefused(e)) { hostDown.set(host, Date.now() + 30 * 60000); if (u < urls.length - 1) break; } /* v484/v507 */
        if (e.status >= 400 && e.status < 500 && e.status !== 429) break; /* 404 etc. : passer à la source suivante sans attendre */
        if (t < tries - 1) await new Promise((r) => setTimeout(r, (delays[Math.min(t, delays.length - 1)] || 0) * (0.8 + Math.random() * 0.4))); } }
    if (u < urls.length - 1) console.error(`source ${new URL(urls[u]).host} injoignable, bascule miroir ${new URL(urls[u + 1]).host}`); }
  const why = last?.cause?.code || last?.cause?.message || '';
  throw new Error(`téléchargement impossible (${urls.map((x) => new URL(x).host).join(' puis ')}) : ${last?.message || 'échec'}${why ? ' — ' + why : ''}`);
}
// Téléchargement rapide : 8 connexions en parallèle sur des morceaux de 8 Mo (si le serveur l'accepte)
async function downloadTry(url, file, quiet = false) {
  const UA = { 'User-Agent': 'BusDirect-indexer (github.com/exodusys/BusDirectV2)' };
  const h = await fetch(url, { method: 'HEAD', headers: UA, redirect: 'follow', signal: AbortSignal.timeout(30000) }).catch(() => null); /* v384 */
  const size = +(h?.headers.get('content-length') || 0);
  if (h?.ok && size > 64e6 && h.headers.get('accept-ranges') === 'bytes') {
    if (existsSync(file)) rmSync(file);
    const fh = await open(file, 'w'), CH = 4 * 1024 * 1024 /* v502 : morceaux de 4 Mo, 16 connexions */, parts = Math.ceil(size / CH), base = PROG.base ?? 0, span = PROG.span ?? 30;
    let next = 0, got = 0, lastP = 0;
    try {
      await Promise.all(Array.from({ length: 16 }, async () => { while (next < parts) { const p = next++, a = p * CH, b = Math.min(size, a + CH) - 1;
        for (let t = 0; ; t++) { const st = stall(); try { /* v384 */
          const r = await fetch(h.url || url, { headers: { ...UA, Range: `bytes=${a}-${b}` }, signal: st.signal }); if (r.status !== 206) throw new Error('HTTP ' + r.status);
          let off = a; for await (const c of r.body) { st.arm(); await fh.write(c, 0, c.length, off); off += c.length; got += c.length;
            if (!quiet && Date.now() - lastP > 3000) { lastP = Date.now(); PROG(base + (got / size) * span, `téléchargement ${Math.round(got / 1e6)} / ${Math.round(size / 1e6)} Mo`); } }
          if (off !== b + 1) throw new Error('morceau incomplet'); break;
        } catch (e) { if (t >= 4) throw e; await new Promise((r) => setTimeout(r, 2000 * (t + 1))); } finally { st.stop(); } } } }));
    } finally { await fh.close(); }
    if (statSync(file).size !== size) throw new Error(`téléchargement incomplet : ${statSync(file).size} / ${size} octets`); /* v429 */
    return;
  }
  return downloadOnce(url, file, quiet); /* v429 : reprise dans download() */
}
async function downloadOnce(url, file, quiet = false) {
  if (existsSync(file)) rmSync(file);
  const st = stall(); /* v384 */
  try {
  const r = await fetch(url, { headers: { 'User-Agent': 'BusDirect-indexer (github.com/exodusys/BusDirectV2)' }, signal: st.signal });
  if (!r.ok) { const e = new Error(url + ' : HTTP ' + r.status); e.status = r.status; throw e; } /* v429 */
  const total = +r.headers.get('content-length') || 0, base = PROG.base ?? 0, span = PROG.span ?? 30; let got = 0, lastP = 0;
  const counter = new TransformStream({ transform(chunk, ctl) { st.arm(); got += chunk.length;
    if (!quiet && total && Date.now() - lastP > 3000) { lastP = Date.now(); PROG(base + (got / total) * span, `téléchargement ${Math.round(got / 1e6)} / ${Math.round(total / 1e6)} Mo`); } ctl.enqueue(chunk); } });
  await pipeline(Readable.fromWeb(r.body.pipeThrough(counter)), createWriteStream(file));
  if (total && got !== total) throw new Error(`téléchargement incomplet : ${got} / ${total} octets`); /* v429 */
  } finally { st.stop(); }
  console.log(`↓ ${url} (${Math.round(statSync(file).size / 1e6)} Mo)`);
}
const lines = (cmd, args) => { const p = spawn(cmd, args, { stdio: ['ignore', 'pipe', 'inherit'] }); p.stdout._readableState.highWaterMark = 1 << 20; return createInterface({ input: p.stdout, crlfDelay: Infinity }); }; /* v502 : tampons de lecture 1 Mo (exports osmium de millions de lignes) */

// ---------- Collecte ----------
export const GEO_TYPES = ['places', 'addr', 'poi', 'stops', 'colors', 'shapes', 'pfaedle', 'walk', 'near'], GEO_DEFAULT = ['places', 'addr', 'poi', 'colors'];
let TYPES = new Set(GEO_DEFAULT); // données choisies pour le pays en cours
let colorsB = 0, colorRows = null, shapeRows = null, walkData = null, walkStops = []; /* v384 : shapeSec/walkSec morts retirés */ // arrêts OSM pour limiter la marche, même si « arrêts » n'est pas coché // sections du moteur // taille du fichier des couleurs (affichée dans la page)
let osmColorSeen = null, osmCollectP = null, osmExported = false; /* v505 : couleurs collectées pendant l'export osm(), pas de second balayage OPL du fichier filtré */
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
const pbfP = new Map(); /* v424 : un seul téléchargement partagé, lancé tôt en parallèle */
const prefetchP = new Map(); /* v502 : extrait du pays suivant téléchargé pendant le traitement du pays en cours */
const pbfFail = new Map(); /* v507 : échec d'extrait mémorisé par pays : tracés/marche/pfaedle/collecte relanceraient sinon chacun les longs réessais Geofabrik */
async function pbf(cc, f) { if (existsSync(f)) return;
  if (pbfFail.has(cc)) throw pbfFail.get(cc);
  if (!pbfP.has(cc)) pbfP.set(cc, prefetchP.get(cc) || download(pbfUrls(cc), f));
  try { await pbfP.get(cc); } catch (e) { pbfFail.set(cc, e); throw e; } finally { pbfP.delete(cc); prefetchP.delete(cc); } }
/* v424 : empreinte des entrées du pays (extrait Geofabrik, swisstopo, types, format,
   meta GTFS si tracés) — pays inchangé = aucun retraitement (sauf bouton pays explicite) */
const GEO_FMT = 'v508'; /* v508 : couleurs relues en OPL (export sans relations route, v505) ; empreinte bumpée : les pays écrits sans couleurs depuis la v505 sont retraités au prochain run */ /* v504 : quais OSM (local_ref) indexés type 5 non affiché, même Arrêts décoché, pour afficher Quai/Voie sur tous les parcours */ /* v498 : section main > 512 Ko en blocs Brotli indépendants de 256 Ko (BDB1) */ /* v478 */ /* v478 : nom/from/to des relations couleurs conservés pour reconnaître les lignes par leurs termini */ /* v470 : tracés exacts, aucune simplification destructive (tous les sommets OSM/pfaedle/GTFS gardés, pfaedle binaire 1e-6°) ; v469 : marche détaillée (coordonnées 1e-5°, simplification ≈2,5 m) ; v465 : simplification tracés réduite */ /* v444 : pays ajouté aux lignes couleurs du pays (7e champ, comme Europe), correspondance téléphone sans ambiguïté */ /* v443 : index des localités dans la base même si Lieux décoché (recherche d'adresse lointaine) ; empreinte bumpée pour ne pas sauter le pays comme inchangé */
async function headSig(url) { for (let t = 0; t < 3; t++) { try { const h = await fetch(url, { method: 'HEAD', headers: { 'User-Agent': 'BusDirect-indexer' }, signal: AbortSignal.timeout(20000), redirect: 'follow' }); /* v483 : un HEAD refusé ne doit pas invalider l'empreinte au premier essai */
  if (h.ok) return (h.headers.get('etag') || '') + '|' + (h.headers.get('last-modified') || '') + '|' + (h.headers.get('content-length') || ''); } catch {}
  if (t < 2) await new Promise((r) => setTimeout(r, 5000 * (t + 1))); } return ''; }
async function countryFp(B, env, cc, types) { const parts = [GEO_FMT, [...types].sort().join(',')];
  const needOsm = [...types].some((t) => t !== 'near');
  const [osmSig, swiSig] = await Promise.all([ /* v502 : HEAD en parallèle */
    needOsm && GEOFABRIK[cc] ? headSig(`https://download.geofabrik.de/europe/${GEOFABRIK[cc]}-latest.osm.pbf`) : '',
    (cc === 'CH' || cc === 'LI') && types.has('addr') ? headSig(cc === 'CH' ? SWISSTOPO_CSV : SWISSTOPO_LI) : '']);
  if (needOsm && GEOFABRIK[cc]) parts.push('osm:' + osmSig);
  if ((cc === 'CH' || cc === 'LI') && types.has('addr')) parts.push('swi:' + swiSig);
  if (types.has('shapes') || types.has('pfaedle')) { const feeds = (await getConfig(env)).filter((f) => f.kind === 'static' && String(f.country || '').toUpperCase() === cc);
    for (const f of feeds) { const hd = await B.head(`idx/${f.id}/meta.json`).catch(() => null); parts.push('gtfs:' + f.id + '|' + (hd?.httpEtag || hd?.size || f.url || '')); } }
  return parts.some((x) => x.endsWith(':') || x === 'osm:' || x === 'swi:') ? '' : createHash('sha1').update(parts.join('||')).digest('hex').slice(0, 16); }
const STOP_TAGS = (t) => t.highway === 'bus_stop' || ['platform', 'stop_position', 'station'].includes(t.public_transport) || ['station', 'halt', 'tram_stop'].includes(t.railway) || t.amenity === 'ferry_terminal' || t.aerialway === 'station';
/* v425 : UN seul filtrage osmium de l'extrait complet pour lieux/POI/adresses/arrêts
   ET couleurs (relations route) — avant, osm() et osmColors() relisaient chacun tout
   l'extrait du pays en parallèle. -t retire les étiquettes des objets seulement
   référencés (membres des relations) ; sortie lz4, plus rapide à écrire et relire.
   v430 : v425 avait mis -R (--omit-referenced) au lieu de -t : les nœuds des
   chemins et membres des relations étaient supprimés, géométries perdues
   (marche Suisse 3 tronçons, lieux/POI/adresses en chemins ou relations aussi). */
const filtP = new Map();
function osmFilters(withAddr) { const filters = [];
  if (TYPES.has('places')) filters.push('nwr/place=city,town,village,suburb,quarter,neighbourhood,hamlet,locality');
  if (TYPES.has('stops') || TYPES.has('walk') || TYPES.has('shapes')) filters.push('nwr/highway=bus_stop', 'nwr/public_transport=platform,stop_position,station', 'nwr/railway=station,halt,tram_stop', 'nwr/amenity=ferry_terminal', 'nwr/aerialway=station');
  if (TYPES.has('poi')) filters.push('nwr/amenity', 'nwr/tourism', 'nwr/shop', 'nwr/leisure=park,stadium,sports_centre,swimming_pool', 'nwr/aeroway=aerodrome,terminal', 'nwr/building=train_station,hospital,university,school', 'nwr/historic', 'nwr/office');
  if (withAddr && TYPES.has('addr')) filters.push('nwr/addr:housenumber');
  if (TYPES.has('colors')) filters.push('r/route=bus,trolleybus,tram,subway,train,light_rail,monorail,ferry,funicular,aerialway');
  return filters; }
async function filtered(cc, withAddr) { const g = `/tmp/geo-${cc}-f.osm.pbf`, filters = osmFilters(withAddr);
  if (!filters.length) return null;
  if (!filtP.has(cc)) filtP.set(cc, (async () => { const f = `/tmp/geo-${cc}.osm.pbf`;
    PROG.base = 20; PROG.span = 30; await pbf(cc, f);
    PROG(52, 'filtrage OpenStreetMap (une seule passe)');
    const t0 = Date.now();
    await run('osmium', ['tags-filter', f, ...filters, '-t', '-f', 'pbf,compress=lz4', '-o', g, '--overwrite']); /* v430 : -t, jamais -R (voir ci-dessus) */
    console.log(`${cc} : filtrage OSM unique en ${Math.round((Date.now() - t0) / 1000)} s (${filters.length} filtres, lieux/POI/adresses/couleurs)`); return g; })());
  try { return await filtP.get(cc); } catch (e) { filtP.delete(cc); throw e; } /* v429 : échec non gardé en cache, un nouvel essai reste possible */ }
/* v505 : UN seul filtrage « voies seules » de l'extrait complet, partagé par les
   tracés OSRM et la marche. Avant : osrm.sh filtrait tout l'extrait, puis walk.mjs
   refiltrait tout l'extrait de son côté (2 balayages complets, France 5,1 Go).
   Le fichier voies contient tout ce que la marche lit (highway, railway=platform,
   public_transport=platform, highway=elevator) ; walk.mjs y refiltre son sous-ensemble,
   osrm.sh reconnaît le suffixe -routes et ne refiltre pas. Lancé dès le téléchargement
   fini, en parallèle de la collecte. */
const routesP = new Map();
function routesFile(cc) { const g = `/tmp/geo-${cc}-routes.osm.pbf`;
  if (!routesP.has(cc)) routesP.set(cc, (async () => { const f = `/tmp/geo-${cc}.osm.pbf`; await pbf(cc, f);
    const t0 = Date.now();
    await run('osmium', ['tags-filter', f, 'nwr/highway', 'nwr/railway', 'nwr/aerialway', 'nwr/route=ferry', 'nwr/barrier',
      'nwr/man_made=pier', 'nwr/public_transport=platform', 'r/type=restriction', 'r/type=route',
      '-f', 'pbf,compress=lz4', '-o', g, '--overwrite']);
    console.log(`${cc} : extrait voies seules (tracés + marche) en ${Math.round((Date.now() - t0) / 1000)} s, ${Math.round(statSync(g).size / 1e6)} Mo`);
    return g; })());
  return routesP.get(cc).catch((e) => { routesP.delete(cc); throw e; }); }
async function osm(cc, withAddr) { let done; osmCollectP = new Promise((r) => { done = r; }); osmColorSeen = TYPES.has('colors') ? new Map() : null; osmExported = false;
  try { return await osmInner(cc, withAddr); } finally { done(); } }
async function osmInner(cc, withAddr) {
  if (!osmFilters(withAddr).some((f) => !f.startsWith('r/route'))) return; /* v425 : couleurs seules = pas d'export lieux/POI */
  const g = await filtered(cc, withAddr); if (!g) return; osmExported = true;
  PROG(62, 'lecture des lieux, POI et arrêts');
  let na = 0, np = 0, nr = 0, tagged = 0, noGeom = 0; /* v430 : garde géométrie par collecte */
  for await (let line of lines('osmium', ['export', g, '-f', 'geojsonseq', '-i', 'sparse_file_array,/tmp/geo-nodes', '--overwrite', '-x', 'print_record_separator=false'])) {
    if (line.charCodeAt(0) === 30) line = line.slice(1);
    if (!line) continue;
    let ft; try { ft = JSON.parse(line); } catch { continue; }
    if (++nr % 50000 === 0) PROG(Math.min(84, 62 + Math.log10(nr) * 3), `lecture OpenStreetMap (${nr.toLocaleString('fr-CH')} éléments)`);
    const t = ft.properties || {};
    if (t.type === 'route') { /* v505 : couleurs lues ici, même déduplication que l'ancien balayage OPL */
      if (osmColorSeen) { const col = t.colour || t.color;
        if (t.ref && col) { const row = [t.ref, t.network || '', t.operator || '', t.route, col, t['colour:text'] || t.text_colour || '', cc, t.name || '', t.from || '', t.to || ''];
          osmColorSeen.set(row.slice(0, 4).join('|') + '|' + col, row); } }
      continue; }
    if (!Object.keys(t).length) continue; /* v425 : membres référencés, pas des lieux */ tagged++; const c = centroid(ft.geometry); if (!c) { noGeom++; continue; } /* v430 */
    const [lo, la] = c;
    if (withAddr && TYPES.has('addr') && t['addr:housenumber'] && (t['addr:street'] || t['addr:place'])) {
      addAddr(cc, t['addr:street'] || t['addr:place'], t['addr:housenumber'], [t['addr:postcode'], t['addr:city'] || t['addr:place'] || ''].filter(Boolean).join(' '), la, lo); na++;
    }
    if (STOP_TAGS(t)) { if (TYPES.has('walk')) walkStops.push([lo, la]);
      /* v504 : numéro de quai/voie OSM conservé même si Arrêts décoché (Suisse 5/8 :
         aucun quai publié, capture 27.12 01:38 ligne 8 sans quai). Type 'q' = index
         quais non affiché en recherche, lu par le téléphone dans la région déjà téléchargée. */
      const pref=String(t.local_ref||t['platform:ref']||((/^(quai|voie|platform|track)\s*\S+/i.test(t.name||''))?t.name:'')).trim().replace(/^(quai|voie|platform|track)\s*/i,'');
      if (pref && t.name) addPlace(cc, t.name, pref, la, lo, 3, 'q');
      if (TYPES.has('stops') && t.name) { addPlace(cc, t.name, t.railway === 'station' ? 'gare' : t.railway || t.highway || t.public_transport || 'arrêt', la, lo, t.railway === 'station' ? 6 : 3, 's'); np++; } continue; }
    const name = t.name; if (!name) continue;
    if (t.place && PLACE_W[t.place]) { if (TYPES.has('places')) { addPlace(cc, name, [t.place, t['addr:postcode']].filter(Boolean).join(' · '), la, lo, PLACE_W[t.place], 'p'); np++; } continue; }
    if (TYPES.has('poi') && (t.amenity || t.tourism || t.shop || t.leisure || t.aeroway || t.building || t.historic || t.office)) {
      const kind = t.amenity || t.tourism || t.shop || t.leisure || t.aeroway || t.historic || t.office || t.building;
      addPlace(cc, name, [String(kind).replace(/_/g, ' '), t['addr:city'] || ''].filter(Boolean).join(' · '), la, lo, t.aeroway ? 6 : 2, 'o'); np++;
    }
  }
  console.log(`${cc} : ${na} adresses et ${np} lieux / POI / arrêts (OpenStreetMap), ${noGeom}/${tagged} éléments sans géométrie`); /* v430 */
  if (tagged > 1000 && noGeom > tagged / 2) throw new Error(`collecte OSM : géométrie absente pour ${noGeom}/${tagged} éléments, ancien moteur conservé`); /* v430 : un filtrage qui perd les nœuds échoue visiblement, par type coché */
}
// Couleurs des lignes : relations OSM type=route (ref, réseau, exploitant, couleur) — lues en OPL, sans géométrie
async function osmColors(cc) {
  /* v505 : si osm() tourne (collecte parallèle), attendre sa fin et prendre les
     couleurs déjà lues dans son export : l'ancien balayage OPL relisait tout le
     fichier filtré une deuxième fois. Couleurs seules = balayage OPL ci-dessous. */
  if (osmCollectP && osmColorSeen) { await osmCollectP; if (osmExported) {
    const rows = [...osmColorSeen.values()]; osmColorSeen = null;
    /* v508 : osmium export ne sort pas les relations type=route (seuls les
       multipolygones sont exportés) : la lecture « pendant la collecte » de la
       v505 rendait 0 couleur pour tous les pays (Suisse 27.12 19:42 : « aucun
       résultat pour : colors ; ancien moteur conservé »). Export vide = repli
       sur le balayage OPL ci-dessous, méthode prouvée avant v505, sur le même
       fichier filtré encore présent (supprimé seulement après la collecte). */
    if (rows.length) { const cz = await gzipA(JSON.stringify(rows)); colorsB = cz.length; colorRows = rows;
      PROG(85, 'couleurs des lignes');
      console.log(`${cc} : ${rows.length} couleurs de lignes (OpenStreetMap, pendant la collecte)`);
      return rows.length; }
    console.log(`${cc} : aucune couleur dans l'export OSM (relations route non exportées), repli balayage OPL du fichier filtré`); } }
  const g = await filtered(cc, !(cc === 'CH' || cc === 'LI')); if (!g) return 0; /* v425 : même fichier filtré que osm(), aucun second balayage de l'extrait */
  PROG(85, 'couleurs des lignes');
  const dec = (v) => v.replace(/%([0-9a-f]+)%/gi, (_, h) => String.fromCodePoint(parseInt(h, 16)));
  const seen = new Map();
  for await (const line of lines('osmium', ['cat', g, '-f', 'opl'])) {
    if (line[0] !== 'r') continue; const m = / T(\S*)/.exec(line); if (!m) continue; /* v425 : relations seulement dans le fichier partagé */
    const t = {}; for (const kv of m[1].split(',')) { const i = kv.indexOf('='); if (i > 0) t[dec(kv.slice(0, i))] = dec(kv.slice(i + 1)); }
    const col = t.colour || t.color; if (!t.ref || !col) continue;
    const row = [t.ref, t.network || '', t.operator || '', t.route, col, t['colour:text'] || t.text_colour || '', cc, t.name || '', t.from || '', t.to || '']; /* v478 : nom/from/to pour désambiguïser les refs identiques */
    seen.set(row.slice(0, 4).join('|') + '|' + col, row);
  }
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
  let qi=0; const EPS=['https://overpass-api.de/api/interpreter','https://overpass.kumi.systems/api/interpreter']; const worker=async(ep)=>{ /* v425 : deux instances Overpass publiques en parallèle, chacune 1 requête à la fois au lieu de 2 sur la même */ while(qi<all.length){ const cc=all[qi++]; k++; /* v384 : curseur, pas shift() */ prog(Math.round(k / all.length * 95), `couleurs Europe : ${cc} (${k}/${all.length})`);
    // Overpass API : seulement les étiquettes des lignes ayant une couleur (quelques Ko–Mo par pays), aucune carte téléchargée
    const q = `[out:json][timeout:120];area["ISO3166-1"="${cc === 'UK' ? 'GB' : cc}"][admin_level=2]->.a;rel(area.a)[type=route][route~"^(bus|trolleybus|tram|subway|train|light_rail|monorail|ferry|funicular|aerialway)$"][~"^colou?r$"~"."];out tags;`;
    let okCc = false; for (let essai = 0; essai < 3; essai++) { try {
      const r = await fetch(EPS[(ep + essai) % EPS.length], /* v425 : réessai sur l'autre instance */ { method: 'POST', signal: AbortSignal.timeout(150000), /* v384 : requête Overpass bornée à 120 s côté serveur */ headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'User-Agent': 'BusDirect-indexer' }, body: 'data=' + encodeURIComponent(q) });
      if (!r.ok) throw new Error('HTTP ' + r.status);
      for (const el of (await r.json()).elements || []) { const t = el.tags || {}, col = t.colour || t.color; if (!t.ref || !col) continue;
        const row = [t.ref, t.network || '', t.operator || '', t.route, col, t['colour:text'] || t.text_colour || '', cc, t.name || '', t.from || '', t.to || '']; seen.set(row.slice(0, 4).join('|') + '|' + col + '|' + cc, row); }
      okCc = true; break; } catch (e) { console.error(`couleurs Europe ${cc} (essai ${essai + 1}) : ${e.message}`); if (essai < 2) await new Promise((r) => setTimeout(r, 20000 * (essai + 1))); /* v384 : pas d'attente après le dernier essai (60 s perdues par pays en échec) */ } }
    if (!okCc) failed++; } }; await Promise.all([worker(0),worker(1)]); /* v425 : 2 pays en parallèle sur 2 instances, jamais 2 requêtes sur la même */
  const rows = [...seen.values()];
  // v363 : ne jamais publier vide (ou très incomplet) par-dessus les couleurs existantes.
  // Run #493 (2026-12-21 23 h 04) : Overpass n'a rien rendu, colors.json 238 815 octets remplacé par [].
  if (!rows.length || (prevRows > 0 && rows.length < prevRows / 2)) throw new Error(`couleurs Europe incomplètes : ${rows.length} lignes (${failed}/${all.length} pays en échec), ancien fichier conservé`);
  const z = await gzipA(JSON.stringify(rows));
  await B.put('geo/EU/colors.json', z, { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } });
  console.log(`Europe : ${rows.length} couleurs de lignes (OpenStreetMap), ${(z.length / 1e6).toFixed(2)} Mo`);
  return { rows: rows.length, bytes: z.length };
}
function centroid(geo) { /* v425 : itératif, aucune fermeture récursive par élément */
  if (!geo) return null;
  if (geo.type === 'Point') return geo.coordinates;
  let sx = 0, sy = 0, n = 0; const st = [geo.coordinates];
  while (st.length) { const a = st.pop(); if (!a) continue;
    if (typeof a[0] === 'number') { sx += a[0]; sy += a[1]; n++; } else for (let i = a.length - 1; i >= 0; i--) st.push(a[i]); }
  return n ? [sx / n, sy / n] : null;
}

// ---------- Écriture par pays (mise à jour incrémentale : seuls les fichiers modifiés sont envoyés) ----------
// geo/<CC>/manifest.json + geo/<CC>/o/<empreinte>.json ; geo/index.json résume les pays en ligne
// Zones (fichiers par clé) écrites seulement si elles ont changé ; taille compressée gardée dans manifest.json
async function removePrefix(B, pre) { const keys = []; let cur;
  do { const l = await B.list({ prefix: pre, cursor: cur, limit: 1000 }); l.objects.forEach((o) => keys.push(o.key)); cur = l.truncated ? l.cursor : null; } while (cur);
  await deleteKeys(B, keys).catch(() => {}); } /* v384 : lots en parallèle */
async function writeCountry(B, cc, prev = {}) { /* v429 : prev = entrée geo/index.json actuelle, garde anti-écrasement */
  /* v384 : shards morts supprimés. Les petits fichiers par clé de 3 lettres ne sont
     plus écrits depuis le moteur unique (jobs toujours vide, manifeste shards:{}),
     mais chaque rue/lieu était encore dupliqué dans les listes par clé. On ne
     garde que le comptage brut (tailles affichées, inchangées) et le nombre de
     clés distinctes (files, inchangé). */
  const raw = { addr: 0, places: 0, poi: 0, stops: 0 }, TY = { p: 'places', o: 'poi', s: 'stops', l: 'addr' } /* v443 : localités comptées dans Adresses */, keySet = new Set();
  for (const s of streets.values()) {
    s.h.sort((a, b) => (parseInt(a[0]) || 0) - (parseInt(b[0]) || 0) || a[0].localeCompare(b[0]));
    let la = 0, lo = 0; for (const h of s.h) { la += h[1]; lo += h[2]; } la /= s.h.length; lo /= s.h.length;
    const L = Math.round(la * 1e5), O = Math.round(lo * 1e5);
    let numsLen = 0; for (const h of s.h) if (h[0]) numsLen += h[0].replace(/[|:]/g, '').length + 2 + String(Math.round(h[1] * 1e5) - L).length + String(Math.round(h[2] * 1e5) - O).length + 1; /* v502 : longueur arithmétique, plus de chaîne construite par rue */
    const ks = keysOf(s.n); for (const k of ks) keySet.add(k);
    raw.addr += (22 + s.n.length + s.z.length + Math.max(0, numsLen - 1)) * ks.size; /* v424 : estimation sans JSON.stringify par rue */
  }
  for (const p of places.values()) {
    const ks = keysOf(p[0]); for (const k of ks) keySet.add(k);
    raw[TY[p[6]] || 'places'] += (22 + p[0].length + p[1].length) * ks.size; /* v424 */
  }
  const pre = `geo/${cc}/o/`, have = new Set(); let cur;
  do { const l = await B.list({ prefix: pre, cursor: cur, limit: 1000 }); l.objects.forEach((o) => have.add(o.key)); cur = l.truncated ? l.cursor : null; } while (cur);
  const man = {}, used = new Set(); const written = 0, bytes = 0; // moteur seul : plus de petits fichiers par lettres
  // ---------- Moteur adresses & lieux : UN fichier binaire hyper compressé par pays (tout ce qui est sélectionné) ----------
  // Format v1 : entiers variables, textes sans doublons, positions en entiers (1e-5°) en différences, numéros de maison en écarts au centre de la rue
  const encEng = (SL, PL, colors, shS, wkS) => { let vb = new Uint8Array(1 << 22), vn = 0; const grow = (n) => { if (vn + n > vb.length) { const nb = new Uint8Array(Math.max(vb.length * 2, vn + n)); nb.set(vb.subarray(0, vn)); vb = nb; } };
    const put = (x) => { grow(5); x >>>= 0; while (x > 127) { vb[vn++] = (x & 127) | 128; x >>>= 7; } vb[vn++] = x; }, zz = (x) => put((x << 1) ^ (x >> 31));
    const S = [], SI = new Map(), si = (t) => { t = String(t ?? ''); let i = SI.get(t); if (i == null) { i = S.length; S.push(t); SI.set(t, i); } return i; };
    const E = [];
    for (const s of SL) { let la = 0, lo = 0; for (const h of s.h) { la += h[1]; lo += h[2]; } la /= s.h.length; lo /= s.h.length;
      /* v490 : suffixes de numéros internés avant l'écriture de la table —
         avant, la table était réécrite après coup via un tableau JS d'un
         nombre par octet + deux copies du corps (pic mémoire régions) */
      for (const h of s.h) if (h[0]) { const m = /^(\d+)(.*)$/.exec(h[0]); if (m) { if (m[2]) si(m[2]); } else si(h[0]); }
      E.push({ t: 0, n: si(s.n), z: si(s.z), L: Math.round(la * 1e5), O: Math.round(lo * 1e5), h: s.h }); }
    const TC = { p: 1, o: 2, s: 3, l: 4, q: 5 }; /* v504 : 5 = quai OSM, non affiché */ /* v443 : 4 = localité (index de recherche, non affiché) */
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
    const all = vb.subarray(0, vn); /* v490 : aucun recopiage du corps */
    const off = {}; for (const k in secOff) if (secOff[k][1]) off[k] = secOff[k];
    return { all, off, n: E.length }; };
  // ---------- Moteur adresses & lieux découpé par région ----------
  // • fichier de base du pays : villes, quartiers, lieux + couleurs des lignes (petit, téléchargé par tous)
  // • un fichier par région (cases de 0,5° ≈ 50 km) : rues et numéros, POI, arrêts, tracés des lignes, chemins à pied
  const { encShapes } = await import('./osrm.mjs'), { encWalk } = await import('./walk.mjs');
  const br11 = gzipA; /* v384 : même pool Brotli 11 borné (8) pour toutes les sections */
  // Sections main / tracés OSM (sh) / marche (walk) en membres Brotli 11 séparés, concaténés :
  // le téléphone télécharge par Range uniquement la section voulue (off = positions compressées).
  const putEng = async (e) => { const all = e.all, off0 = e.off || {};
    const vlen = (n) => { let l = 1; while (n > 127) { n >>>= 7; l++; } return l; };
    const first = Math.min(...['sh', 'walk'].filter((k) => off0[k]).map((k) => off0[k][0] - vlen(off0[k][1])), all.length);
    const parts = [['main', all.subarray(0, first)]];
    const bufs = [], off = {}; let pos = 0;
    for (const [k, u] of parts) { let b;
      if (u.length > 524288) { /* v498 : main en blocs BDB1 de 256 Ko en clair, décompressés un par un sur le téléphone */
        const slices = []; for (let o = 0; o < u.length; o += 262144) slices.push(u.subarray(o, o + 262144));
        const comp = await parBr(slices, (x) => br11(x)); /* v502 */
        const head = [0x42, 0x44, 0x42, 0x31]; const put = (x) => { x >>>= 0; while (x > 127) { head.push((x & 127) | 128); x >>>= 7; } head.push(x); };
        put(u.length); put(comp.length); for (const c of comp) put(c.length);
        b = Buffer.concat([Buffer.from(head), ...comp.map((c) => Buffer.from(c))]);
      } else b = await br11(u);
      off[k] = [pos, b.length]; bufs.push(b); pos += b.length; }
    if (e.shParts) { const start = pos;
      const comp = await parBr(e.shParts.segs, async (x, i) => { const c = await br11(x); e.shParts.segs[i] = null; return c; }); /* v502 : 4 flux Brotli en parallèle (pool), tronçon libéré après compression */
      const iw = []; const put = (x) => { x >>>= 0; while (x > 127) { iw.push((x & 127) | 128); x >>>= 7; } iw.push(x); };
      put(comp.length); let ph = 0; e.shParts.hashes.forEach((h, i) => { put(h - ph); ph = h; put(comp[i].length); });
      const ib = await br11(Uint8Array.from(iw)); off.shi = [pos, ib.length]; bufs.push(ib); pos += ib.length;
      for (const b of comp) { bufs.push(b); pos += b.length; }
      off.sh = [start, pos - start]; }
    if (e.walkParts) { const start = pos;
      const comp = await parBr(e.walkParts.lazy, (t) => br11(e.walkParts.enc(t.w, t.e))); /* v502 : tuiles encodées/compressées en parallèle borné */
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
  /* v443 : Adresses cochées mais Lieux décochés = base vide, le téléphone ne sait pas
     dans quelle région chercher une adresse lointaine (« Rue centrale 42 Conthey »
     depuis Genève, 24.12 : aucun résultat alors que la rue est dans la région 92_14).
     Index des localités dérivé des zones des rues, dans la base, type 4 non affiché.
     Seulement si Lieux décochés : sinon les lieux couvrent déjà les localités. */
  if (TYPES.has('addr') && !TYPES.has('places')) { const loc = new Map();
    for (const st of streets.values()) { const nm = String(st.z || '').replace(/^\d{4,5}\s+/, '').trim(); if (!nm) continue;
      let la = 0, lo = 0; for (const h of st.h) { la += h[1]; lo += h[2]; } const w = Math.max(1, st.h.length);
      const a = loc.get(nm) || [0, 0, 0]; a[0] += (la / w) * w; a[1] += (lo / w) * w; a[2] += w; loc.set(nm, a); }
    for (const [nm, a] of loc) addPlace(cc, nm, 'localité', a[0] / a[2], a[1] / a[2], 5 + Math.log10(a[2]), 'l');
    if (loc.size) console.log(`${cc} : index des localités ${loc.size} (Lieux décochés, recherche d'adresses lointaines)`); }
  const PL = [...places.values()], base = encEng([], PL.filter((p) => ['p', 'l'].includes(p[6] || 'p')), colorRows, null, null); colorRows = null; /* v490 */
  const bpP = putEng(base); /* v384 : base compressée pendant la préparation des régions */
  const RGN = new Map(), rg = (k) => RGN.get(k) || RGN.set(k, { s: [], p: [], sh: [], w: [], e: [] }).get(k);
  for (const s of streets.values()) { let la = 0, lo = 0; for (const h of s.h) { la += h[1]; lo += h[2]; } rg(rkOf(la / s.h.length, lo / s.h.length)).s.push(s); }
  for (const p of PL) if (!['p', 'l'].includes(p[6] || 'p')) rg(rkOf(p[2], p[3])).p.push(p); /* v443 : localités base seulement */
  for (const r of shapeRows || []) rg(rkOf(r[1][1], r[1][0])).sh.push(r);
  if (walkData) { for (const w of walkData.ways) { const ks = new Set(), p = w[1]; for (let i = 0; i < p.length; i += 2) ks.add(rkOf(p[i] / 1e5, p[i + 1] / 1e5)); for (const k of ks) rg(k).w.push(w); } // tronçon à cheval : dans les deux régions /* v490 : points aplatis */
    for (const e of walkData.elev || []) rg(rkOf(e[0] / 1e5, e[1] / 1e5)).e.push(e); }
  /* v384 : régions encodées/compressées 4 à la fois (Brotli global borné à 8),
     résultat rangé dans l'ordre trié d'origine : manifeste et empreinte hv
     identiques à l'exécution en série. */
  /* v490 : compteurs gardés, puis les Maps de collecte libérées avant
     l'encodage des régions (les régions tiennent les objets) */
  const cntEarly = { p: 0, o: 0, s: 0 }; for (const p of PL) if (cntEarly[p[6]] != null) cntEarly[p[6]]++;
  const nStreets = streets.size; streets.clear(); places.clear(); shapeRows = null; walkData = null;
  console.log(`${cc} : mémoire avant écriture — tas ${Math.round(process.memoryUsage().heapUsed / 1048576)} Mo, RSS ${Math.round(process.memoryUsage().rss / 1048576)} Mo`); /* v490 : preuve au prochain run */
  const regEntries = [...RGN].sort(), regOut = new Array(regEntries.length);
  let ri = 0, regDone = 0;
  const regPar = PL.length + nStreets > 500000 ? 2 : PL.length + nStreets > 150000 ? 3 : 4; /* v505 : régions en parallèle même gros pays (pool Brotli partagé borne la mémoire) ; v490 : série > 500 000 (run #627 OOM, accumulations depuis supprimées) */
  await Promise.all([...Array(Math.min(regPar, regEntries.length || 1))].map(async () => {
    while (ri < regEntries.length) {
      const idx = ri++, [k, x] = regEntries[idx];
      const e = encEng(x.s, x.p, [], null, null); if (x.sh.length) e.shParts = encShapes(x.sh);
      if (x.w.length) { const tiles = new Map(); // marche par tuile 0,02° : correspondance = tuiles autour des deux arrêts seulement
        for (const w of x.w) { const ks = new Set(), p = w[1]; for (let i = 0; i < p.length; i += 2) ks.add(Math.floor(p[i] / 2000) * 100000 + Math.floor(p[i + 1] / 2000)); for (const k of ks) { let t = tiles.get(k); if (!t) tiles.set(k, t = { w: [], e: [] }); t.w.push(w); } }
        for (const ev of x.e) { const k = Math.floor(ev[0] / 1000) * 100000 + Math.floor(ev[1] / 1000); let t = tiles.get(k); if (!t) tiles.set(k, t = { w: [], e: [] }); t.e.push(ev); }
        const ks = [...tiles.keys()].sort((a, b) => a - b);
        e.walkParts = { keys: ks, lazy: ks.map((k) => tiles.get(k)), enc: encWalk }; } /* v490 : tuiles encodées une à une dans putEng, pas toutes en mémoire */
      const r = await putEng(e);
      regOut[idx] = [k, { h: r.h, b: r.b, off: r.off }, e.n];
      regDone++; PROG(92 + (regDone / Math.max(1, RGN.size)) * 6, `moteur : région ${regDone} / ${RGN.size}`);
    }
  }));
  const bp = await bpP;
  const reg = {}; let total = bp.b, nAll = base.n;
  for (const [k, v, n] of regOut) { reg[k] = v; total += v.b; nAll += n; }
  /* v429 : jamais publier un moteur quasi vide par-dessus un moteur sain (capture
     24.12 03 h 42 : tracés en échec, moteur suisse réécrit à 3 209 octets, walk
     2 tuiles, ancien moteur et ses fichiers supprimés). Si les types cochés
     couvrent ceux déjà publiés et que la taille chute de plus de moitié, on
     refuse AVANT le manifeste et avant toute suppression : l'ancien manifeste
     et ses fichiers restent en place, les nouveaux fichiers orphelins sont
     balayés par cleanOrphans. Décocher des types reste possible (chute voulue). */
  const prevTypes = (prev.types || []).filter((t) => t !== 'pfaedle');
  if (prev.eng > 100000 && total < prev.eng / 2 && prevTypes.every((t) => TYPES.has(t)))
    throw new Error(`moteur quasi vide (${total} octets contre ${prev.eng} avant) : ancien moteur conservé, relance « Mettre à jour »`);
  const hE = createHash('sha1').update(bp.h + '|' + Object.entries(reg).map(([k, v]) => k + ':' + v.h).join(',')).digest('hex').slice(0, 16);
  let hist = [], oldAt = null; try { const mo = await B.get(`geo/${cc}/manifest.json`); if (mo) { const { gunzip } = await import('node:zlib'); let u = new Uint8Array(await mo.arrayBuffer()); if (u[0] === 0x1f && u[1] === 0x8b) u = await new Promise((res, rej) => gunzip(u, (e, b) => (e ? rej(e) : res(b)))); /* v384 */ const om = JSON.parse(new TextDecoder().decode(u)); hist = om.engine?.hist || []; if (om.engine?.hv === hE) oldAt = om.engine.at; } } catch {}
  const how = process.env.GITHUB_EVENT_NAME === 'schedule' ? 'auto' : 'manuel';
  if (!oldAt) hist = [...hist, { at: Date.now(), how, h: hE, b: total }].slice(-30); // nouvelle version publiée
  const geoEng = { h: bp.h, off: bp.off, hv: hE, rg: RG, reg, b: total, n: nAll, at: oldAt || Date.now(), how: oldAt ? (hist.at(-1)?.how || how) : how, hist };
  console.log(`${cc} : moteur adresses & lieux — base ${(bp.b / 1e6).toFixed(2)} Mo + ${RGN.size} régions, ${(total / 1e6).toFixed(1)} Mo en tout (plus grosse région ${(Math.max(0, ...Object.values(reg).map((v) => v.b)) / 1e6).toFixed(2)} Mo)`);
  if (!oldAt) await B.put(`geo/${cc}/manifest.json`, await gzipA(JSON.stringify({ at: new Date().toISOString(), shards: man, engine: geoEng })), { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } }); /* v447 : manifeste identique non réécrit */
  const gone = [...have].filter((k) => !used.has(k));
  await deleteKeys(B, gone); /* v384 */
  const cnt = cntEarly; /* v490 : compté avant libération des Maps */
  /* v384 : bloc « near » mort supprimé (if(false)) et ses suppressions R2 à chaque
     pays aussi : les anciens fichiers near/ et colors.json sont balayés par
     cleanOrphans en fin de job, comme tout orphelin. */
  const sizes = {}; for (const t of Object.keys(raw)) if (raw[t]) sizes[t] = Math.round(raw[t] * 0.3); /* estimation historique (ratio de repli) */
  const r = { at: new Date().toISOString(), sizes, regs: Object.keys(reg), near: TYPES.has('near') && nStreets ? 1 : 0, eng: geoEng ? geoEng.b : 0, streets: nStreets, places: cnt.p, poi: cnt.o, stops: cnt.s, types: [...TYPES], files: keySet.size, bytes, written, removed: gone.length };
  console.log(`${cc} : ${r.streets} rues, ${r.places} lieux, ${r.files} fichiers (${written} écrits, ${gone.length} supprimés)`);
  return r; /* v490 : Maps déjà libérées */
}
async function removeCountry(B, cc) {
  let cur, n = 0;
  do { const l = await B.list({ prefix: `geo/${cc}/`, cursor: cur, limit: 1000 }); if (l.objects.length) { await B.delete(l.objects.map((o) => o.key)); n += l.objects.length; } cur = l.truncated ? l.cursor : null; } while (cur);
  console.log(`${cc} : retiré (${n} fichiers supprimés)`);
}

/* v447 : avant de sauter un pays inchangé, vérifier que les fichiers installés
   sont bien sur R2 (manifeste + base + régions + index pfaedle). Manquant = retraitement. */
async function geoInstalled(B, env, cc, types) {
  try {
    if (!types.size) return false;
    const feeds = (await getConfig(env)).filter((f) => f.kind === 'static' && String(f.country || '').toUpperCase() === cc);
    if (types.has('pfaedle')) for (const f of feeds) if (!(await B.head(`geo/${cc}/pfaedle/${f.id}/shapes-index.json.br`).catch(() => null))) return false;
    if ([...types].every((t) => t === 'pfaedle')) return feeds.length > 0;
    const mo = await B.get(`geo/${cc}/manifest.json`).catch(() => null); if (!mo) return false;
    let u = new Uint8Array(await mo.arrayBuffer());
    if (u[0] === 0x1f && u[1] === 0x8b) { const { gunzip } = await import('node:zlib'); u = await new Promise((res, rej) => gunzip(u, (e, b) => (e ? rej(e) : res(b)))); }
    else if (u[0] !== 0x7b) { const { brotliDecompress } = await import('node:zlib'); u = await new Promise((res, rej) => brotliDecompress(u, (e, b) => (e ? rej(e) : res(b)))); }
    const man = JSON.parse(new TextDecoder().decode(u)), eng = man.engine || {};
    if (!eng.h) return false;
    /* v501 : bundle régions + commun = copie canonique, les fichiers
       d'origine geo/<cc>/o/ sont supprimés par la publication ; les
       exiger ici retraitait le pays à chaque lancement manuel. */
    if (!(await B.head(`pub/country/${cc}-common.bin`).catch(() => null))) return false;
    if (Object.keys(eng.reg || {}).length && !(await B.head(`pub/country/${cc}-regions.bin`).catch(() => null))) return false;
    return true;
  } catch { return false; }
}
let currentB = null;
/* v505 : pays en parallèle, un runner GitHub par pays (comme les sources GTFS,
   au lieu de 14 pays en série sur un seul runner, run #646 : 5 h 38 annulé).
   Modes : BD_GEO_PLAN (liste des pays -> matrice du workflow), BD_GEO_CC=<pays>
   (un seul pays, écrit un fragment cfg/geo_frag_<pays> au lieu de geo/index.json),
   BD_GEO_FINAL (fusionne les fragments dans geo/index.json, suppressions des
   décochés, nettoyage, statut final), aucun = ancien mode série complet. */
export async function main(B) {
  currentB = B;
  const PLAN = process.env.BD_GEO_PLAN === '1', ONE = process.env.BD_GEO_CC || '', FINAL = process.env.BD_GEO_FINAL === '1';
  const RUNID = process.env.GITHUB_RUN_ID || '';
  // Pays choisis dans sources.html (onglet « Adresses & lieux ») ; sinon ceux des sources GTFS installées.
  // Une demande peut viser certains pays seulement (bouton « Préparer » d'un pays).
  const env = withCfg({ BUCKET: B, _bdCache: 1 }); /* v384 : config partagée */
  if (!ONE && !FINAL) await env.CFG.put('geo_stop', 'false'); // un arrêt demandé avant le démarrage ne bloque pas cette exécution
  const cfg = JSON.parse((await env.CFG.get('geo')) || '{}');
  const job = process.env.BD_GEO_JOB ? JSON.parse(process.env.BD_GEO_JOB) : JSON.parse((await env.CFG.get('geo_job')) || '{}'); /* v505 : job figé par le plan, geo_job effacé ensuite */
  // lancement automatique (planifié chaque lundi par GitHub) : seulement si la fréquence choisie est atteinte (Sources → Adresses & lieux)
  let notDue = false;
  if (!ONE && !FINAL && process.env.GITHUB_EVENT_NAME === 'schedule') { const A = cfg.auto ?? 7; const last = +(await env.CFG.get('geo_last').catch(() => 0)) || 0;
    if (!A || Date.now() - last < (A - 0.5) * 864e5) { console.log(A ? `mise à jour automatique : pas encore due (tous les ${A} jours)` : 'mise à jour manuelle : rien d’automatique'); notDue = true; } }
  if (notDue && !PLAN) return;
  if (!ONE && !FINAL && !notDue) { await env.CFG.put('geo_last', String(Date.now())).catch(() => {}); await env.CFG.put('geo_job', '{}'); }
  const forceGeo = !!job.force && process.env.GITHUB_EVENT_NAME !== 'schedule'; /* v466 : bouton Mettre à jour manuellement = retraitement forcé même déjà installé mêmes types ; Préparer garde le saut v448 */
  if (forceGeo) console.log('Mise à jour manuelle forcée : aucun pays coché sauté, publication ensuite');
  const fromFeeds = (await getConfig(env)).map((f) => String(f.country || '').toUpperCase());
  const euCfgTypes = cfg.types && Array.isArray(cfg.types.EU) ? cfg.types.EU : null; /* v437 : types.EU fait foi ; l'ancien drapeau europeColors ne réactive plus des couleurs décochées dans la carte Europe */
  const wanted0 = [...new Set([...(cfg.countries ? cfg.countries : fromFeeds), ...(!euCfgTypes && cfg.europeColors ? ['EU'] : [])])].filter((c) => GEOFABRIK[c] || c === 'EU');
  /* v397 : Europe = toutes les cases comme un pays. Les types EU hors couleurs sont un agrégat :
     préparés pays par pays (42 pays Geofabrik), jamais un moteur Europe unique. Coûts mesurés
     23.12.2026 : extraits DE 4,9 Go, FR 5,1 Go, GB 2,2 Go, IT 2,3 Go, CH 0,55 Go, Europe ≈36 Go ;
     moteur CH tracés+marche 17,3 Mo réels, couleurs EU 0,18 Mo réels. Tout coché = plusieurs
     heures et possiblement 1 à 3 Go R2 (estimation) : découpage ci-dessous, reprise, petits pays
     d'abord, pays déjà préparés avec les mêmes cases sautés, données existantes jamais effacées
     par le seul décochage de l'Europe (entrées eu:true protégées de la suppression). */
  const euTypes = [...new Set(euCfgTypes || (cfg.europeColors ? ['colors'] : []))].filter((t) => GEO_TYPES.includes(t)); /* v437 */
  const euExtra = euTypes.filter((t) => t !== 'colors');
  const euActive = euExtra.length && wanted0.includes('EU') && (!job.only || job.only.includes('EU'));
  const PBF_GO = { CH:.55,LI:.01,DE:4.9,FR:5.1,IT:2.3,AT:.8,NL:1.4,BE:.7,LU:.06,ES:1.5,PT:.5,GB:2.2,IE:.4,DK:.5,SE:.9,NO:.7,FI:.6,PL:2.1,CZ:.7,SK:.3,HU:.5,SI:.2,HR:.3,RO:.6,BG:.3,GR:.4,EE:.15,LV:.2,LT:.25,RS:.25,BA:.15,ME:.05,MK:.08,AL:.08,UA:.8,MD:.1,IS:.1,MT:.02,CY:.05,XK:.05,AD:.01,MC:.01 };
  const euCountries = Object.keys(GEOFABRIK).sort((a, b) => (PBF_GO[a] || 1) - (PBF_GO[b] || 1));
  const explicit = new Set(wanted0.filter((c) => c !== 'EU'));
  const wanted = euActive ? [...new Set([...wanted0, ...euCountries])] : wanted0;
  let list = (job.only ? job.only.filter((c) => wanted.includes(c)) : wanted);
  const euScope = !job.only || job.only.includes('EU'); /* v437 : retrait Europe seulement sur Mettre à jour Europe ou général */
  if (euScope && wanted.includes('EU') && !list.includes('EU')) list = ['EU', ...list]; /* v437 : même couleurs décochées, le passage EU supprime geo/EU/colors.json */
  if (euActive) list = [...new Set([...(euTypes.includes('colors') ? ['EU'] : []), ...list.filter((c) => explicit.has(c)), ...euCountries])];
  if (FINAL && process.env.BD_GEO_LIST) list = process.env.BD_GEO_LIST === 'NONE' ? [] : process.env.BD_GEO_LIST.split(',').filter(Boolean); /* v505 : liste figée par le plan */
  const fullList = list;
  if (ONE) list = fullList.includes(ONE) ? [ONE] : [];
  const feedCC = new Set((await getConfig(env)).filter((f) => f.kind === 'static').map((f) => String(f.country || '').toUpperCase()));
  const euSkipped = [], euPending = []; let euDone = 0;
  const euSig = euExtra.slice().sort().join(',');
  const runStart = Date.now(), euBudgetMs = (+process.env.GEO_EU_BUDGET_MIN || 240) * 60e3; /* job timeout 340 min : on s'arrête avant, reprise au lancement suivant */
  const idxObj = await B.get('geo/index.json'), index = idxObj ? await idxObj.json() : { countries: {} };
  let geoDirty = false; /* v447 */ const st = { running: true, run: RUNID, startedAt: new Date().toISOString(), countries: fullList, done: [], errors: {}, items: {} }; /* v505 */
  for (const cc of list) st.items[cc] = { kind: 'geo', country: cc, state: 'queued', pct: 0, step: 'En attente', types: [...new Set((cfg.types && cfg.types[cc]) || GEO_DEFAULT)], typePct: {}, typeStep: {}, queuedAt: Date.now(), updatedAt: Date.now(), error: null }; /* v445 : détail État par pays/type */
  const geoTypeOf = (w) => /pfaedle/i.test(w) ? 'pfaedle' : /couleur/i.test(w) ? 'colors' : /chemin|marche|walk/i.test(w) ? 'walk' : /tracé|shape|osrm/i.test(w) ? 'shapes' : /adresse|rue|swisstopo/i.test(w) ? 'addr' : /poi/i.test(w) ? 'poi' : /lieu|place/i.test(w) ? 'places' : null;
  const geoItem = (cc, patch) => { if (!cc) return; const it = st.items[cc] || (st.items[cc] = { kind: 'geo', country: cc, types: [], typePct: {}, typeStep: {} }); Object.assign(it, patch, { updatedAt: Date.now(), error: st.errors[cc] || patch.error || null }); };
  const statusKey = ONE ? `geo_status_${ONE}` : 'geo_status'; /* v505 : statut par pays, fusionné par admin.js et le job final */
  const status = async (step, cc) => { st.step = step; st.current = cc || null; st.beat = new Date().toISOString(); if (cc) geoItem(cc, { state: st.done.includes(cc) ? 'done' : 'running', step, pct: st.cpct || 0, startedAt: st.items[cc]?.startedAt || Date.now() }); await env.CFG.put(statusKey, JSON.stringify(st)).catch(() => {}); };
  /* v505 : en mode un pays, geo/index.json n'est jamais écrit (courses entre runners) :
     un fragment par pays, fusionné par le job final. */
  const writeFrag = async (cc) => { if (!cc) return;
    await env.CFG.put(`geo_frag_${cc}`, JSON.stringify({ cc, run: RUNID, at: Date.now(),
      entry: index.countries[cc] ?? null, done: st.done.includes(cc), error: st.errors[cc] || null,
      fatal: st.fatal || null, dirty: geoDirty, euSkipped })).catch(() => {}); };
  const saveIndex = async (cc) => { if (ONE) return writeFrag(cc || ONE);
    await B.put('geo/index.json', await gzipA(JSON.stringify(index)), { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } }); };
  let lastP = 0;
  // Bouton « Arrêter » ou « Retirer » : on interrompt tout de suite, même au milieu d'un pays
  const watch = setInterval(async () => {
    if (JSON.parse((await env.CFG.get('geo_stop').catch(() => 'false')) || 'false') !== true) return;
    clearInterval(watch); console.log('Arrêt demandé : interruption immédiate');
    for (const ch of KIDS) try { ch.kill('SIGKILL'); } catch {}
    try { execFileSync('bash', ['-c', 'docker rm -f $(docker ps -aq --filter name=osrm-) $(docker ps -aq --filter name=pfaedle-) >/dev/null 2>&1 || true; pkill osmium || true']); } catch {}
    st.running = false; st.step = 'arrêté'; st.endedAt = new Date().toISOString();
    await env.CFG.put(statusKey, JSON.stringify(st)).catch(() => {}); if (!ONE) await env.CFG.put('geo_stop', 'false').catch(() => {}); /* v505 : le job final constate l'arrêt */
    process.exit(0);
  }, 4000); watch.unref?.();
  PROG = (pct, what) => { st.cpct = Math.round(pct); st.cstep = what; const cc = st.current, t = geoTypeOf(what); if (cc) { const it = st.items[cc] || {}; if (t) { it.typePct = { ...(it.typePct || {}), [t]: Math.round(pct) }; it.typeStep = { ...(it.typeStep || {}), [t]: what }; } geoItem(cc, { state: 'running', pct: Math.round(pct), step: what, typePct: it.typePct || {}, typeStep: it.typeStep || {} }); } if (Date.now() - lastP > 10000) { /* v384 : statut geo coalescé 10 s */ lastP = Date.now(); st.beat = new Date().toISOString(); env.CFG.put(statusKey, JSON.stringify(st)).catch(() => {}); } };
  if (PLAN) { /* v505 : liste pour la matrice GitHub + statut initial (pays en attente) */
    const countries = notDue || !list.length ? ['NONE'] : list;
    if (!notDue) await env.CFG.put('geo_status', JSON.stringify({ ...st, beat: new Date().toISOString(), step: 'démarrage (pays en parallèle)' })).catch(() => {});
    console.log('Plan Adresses & lieux : ' + countries.join(', '));
    if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT,
      `countries=${JSON.stringify(countries)}\njob=${JSON.stringify(job)}\nlist=${countries.join(',')}\n`);
    return; }
  if (ONE === 'NONE' || (FINAL && !list.length && process.env.BD_GEO_LIST === 'NONE')) { console.log('Adresses & lieux : rien à faire (pas encore due)'); return; }
  // Pays décochés : retirés de R2 (jamais en mode un pays : job final)
  for (const cc of Object.keys(index.countries)) if (!ONE && !(FINAL && list.includes(cc)) && (!wanted.includes(cc) || (euScope && cc !== 'EU' && index.countries[cc]?.eu && !explicit.has(cc) && !euExtra.length))) {
    /* v437 (Chris : décocher + Mettre à jour = fichiers supprimés sur R2) : l'agrégat Europe retiré
       (Europe décochée ou plus aucun type Europe hors couleurs) supprime aussi les pays préparés via
       Europe et non cochés individuellement. Avant, eu:true les protégeait pour toujours. */
    if (index.countries[cc]?.eu && wanted.includes(cc) && !euScope) continue;
    if (index.countries[cc]?.eu && wanted.includes('EU') && euExtra.length) continue; /* agrégat toujours actif : réécrit pays par pays ci-dessous */
    geoDirty = true; await status(`${cc} : suppression`, cc); await removeCountry(B, cc); delete index.countries[cc]; }
  console.log('Pays à préparer : ' + (list.join(', ') || 'aucun'));
  if (!FINAL) for (const cc of list) { /* v505 : le job final ne retraite aucun pays, il fusionne */
    if (JSON.parse((await env.CFG.get('geo_stop')) || 'false')) { await status('arrêté'); break; }
    st.cpct = 0; st.cstep = 'démarrage'; geoItem(cc, { state: 'running', pct: 0, step: 'démarrage', startedAt: Date.now(), endedAt: null });
    await status(`${cc} : préparation (${st.done.length + 1}/${list.length})`, cc);
    TYPES = new Set((cfg.types && cfg.types[cc]) || GEO_DEFAULT); if (TYPES.has('near')) TYPES.add('addr'); /* v396 : near seul écrivait un moteur vide */ const failed = new Set(); geoItem(cc, { types: [...TYPES] });
    if (euActive && cc !== 'EU') {
      const viaEU = !explicit.has(cc);
      if (viaEU) TYPES = new Set(euExtra); else euExtra.forEach((t) => TYPES.add(t)); /* union : le choix du pays n'est jamais retiré */
      for (const t of ['shapes', 'pfaedle']) if (TYPES.has(t) && !feedCC.has(cc) && !(explicit.has(cc) && ((cfg.types && cfg.types[cc]) || []).includes(t))) { TYPES.delete(t); if (!euSkipped.includes(cc)) euSkipped.push(cc); } /* tracés sans GTFS : signalés dans le résumé EU, pas un échec du pays entier */
      if (TYPES.has('near')) TYPES.add('addr');
      const prev = index.countries[cc];
      /* v447 : pas de saut Europe aveugle, l'empreinte ci-dessous décide immédiatement */
      if (!ONE && Date.now() - runStart > euBudgetMs) { /* v505 : pays en parallèle, pas de budget de run par pays */ euPending.push(...list.slice(list.indexOf(cc)).filter((c) => c !== 'EU' && !st.done.includes(c))); console.log(`Europe : budget de run atteint, reste ${euPending.length} pays à reprendre`); break; }
    }
    if (cc === 'EU') { /* v397 : couleurs ici, autres cases par pays ci-dessous */
      if (!euTypes.includes('colors')) { /* v437 : couleurs Europe décochées = fichier supprimé, pas seulement non régénéré */
        geoDirty = true; await B.delete('geo/EU/colors.json').catch(() => {});
        if (euTypes.length) index.countries.EU = { ...(index.countries.EU || {}), at: new Date().toISOString(), colors: 0, sizes: {}, types: euTypes };
        else delete index.countries.EU;
        await saveIndex(cc); /* v505 */
        console.log('EU : couleurs décochées, geo/EU/colors.json supprimé'); st.done.push(cc); st.cpct = 100; continue; }
      if (!forceGeo && process.env.GITHUB_EVENT_NAME !== 'schedule' && +(index.countries.EU?.colors || 0) > 0 && await B.head('geo/EU/colors.json').catch(() => null)) {
        console.log('EU : couleurs déjà installées, sautées immédiatement (rafraîchissement au passage automatique)'); st.done.push(cc); st.cpct = 100; continue; } /* v447 */
      geoDirty = true;
      try { const n = await europeColors(B, (p, w) => PROG(p, w), index.countries.EU?.colors || 0); index.countries.EU = { ...(index.countries.EU || {}), at: new Date().toISOString(), colors: n.rows, sizes: { colors: n.bytes }, types: euTypes };
        await saveIndex(cc); /* v505 */ st.done.push(cc); st.cpct = 100; }
      catch (e) { console.error('EU couleurs : ' + e.message); st.errors[cc] = 'couleurs Europe : ' + e.message; } continue; }
    /* v424 : pays inchangé (même extrait, mêmes types, même format) sauté en quelques
       HEAD au lieu de tout retraiter ; bouton pays explicite = forcé, comme avant */
    const ccT0 = Date.now();
    /* v448 (Chris : déjà installé = sauter immédiatement au prochain fichier) :
       en lancement manuel, un pays déjà installé avec exactement les mêmes
       types et ses fichiers présents sur R2 est sauté sans même calculer
       l'empreinte. Avant, l'empreinte incluait la version de format (bumpée
       v443/v444), l'extrait Geofabrik du jour et l'etag du meta GTFS : la
       Suisse installée à 16 h 22 était retraitée entièrement à 18 h 11
       (71 % à 18 h 20) alors que rien n'avait été décoché ni ajouté.
       Le rafraîchissement reste au passage automatique planifié (fréquence
       Sources), qui garde le contrôle d'empreinte ci-dessous. Types ajoutés
       ou retirés = retraitement, comme avant. */
    if (!forceGeo && process.env.GITHUB_EVENT_NAME !== 'schedule') { /* v466 : forcé = pas de saut v448 */
      const prevT = index.countries[cc]?.types || [];
      if (prevT.length === TYPES.size && [...TYPES].every((t) => prevT.includes(t)) && await geoInstalled(B, env, cc, TYPES)) {
        console.log(`${cc} : déjà installé (mêmes types, fichiers présents), sauté immédiatement en ${Date.now() - ccT0} ms`);
        st.done.push(cc); st.cpct = 100; continue;
      }
    }
    const fp = await countryFp(B, env, cc, TYPES).catch(() => '');
    if (!forceGeo && fp && index.countries[cc]?.fp === fp /* v466 : forcé = pas de saut empreinte */ && (index.countries[cc].types || []).length === TYPES.size && [...TYPES].every((t) => (index.countries[cc].types || []).includes(t))) { /* v437/v447 : saut même bouton pays explicite, fichiers vérifiés présents */
      if (await geoInstalled(B, env, cc, TYPES)) { console.log(`${cc} : déjà installé (empreinte ${fp}), sauté immédiatement en ${Date.now() - ccT0} ms`); st.done.push(cc); st.cpct = 100; continue; }
      console.log(`${cc} : empreinte identique mais fichier installé manquant, retraitement`); }
    // pfaedle seul coché (aucun type du moteur adresses & lieux) : on ne régénère que les tracés.
    // Le moteur existant, ses fichiers et leurs tailles restent intacts dans R2 — sinon cocher
    // pfaedle seul écrasait adresses, lieux, POI et couleurs par un moteur vide (incident 2026-12-18 23 h 12).
    if (![...TYPES].some((t) => t !== 'pfaedle')) {
      const prev = index.countries[cc] || {}; geoDirty = true;
      try {
        if (TYPES.has('pfaedle')) {
          const { buildPfaedle } = await import('./pfaedle.mjs');
          const feeds = (await getConfig(env)).filter((f) => f.kind === 'static' && String(f.country || '').toUpperCase() === cc);
          await pbf(cc, `/tmp/geo-${cc}.osm.pbf`);
          const pf = await buildPfaedle(B, feeds, cc, `/tmp/geo-${cc}.osm.pbf`, (p, w) => PROG(p, w)); if (!pf?.count) throw new Error('aucun tracé pfaedle produit (horaire GTFS du pays installé ?)');
          index.countries[cc] = { ...prev, ...(euActive ? { eu: true, euSig } : {}), ...(fp ? { fp } : {}), at: new Date().toISOString(),
            types: [...new Set([...(prev.types || []), 'pfaedle'])],
            sizes: { ...(prev.sizes || {}), ...(pf?.bytes ? { pfaedle: pf.bytes } : {}) } };
        } else if (!TYPES.size) { /* v437 : tout décoché + Mettre à jour = pays retiré de R2 (avant : « on ne touche à rien », rien n'était supprimé) */
          await removeCountry(B, cc); delete index.countries[cc]; console.log(`${cc} : aucun type coché, données Adresses & lieux supprimées de R2`); }
        else if (index.countries[cc] && (prev.types || []).some((t) => t !== 'pfaedle')) { /* v437 : il ne reste que pfaedle coché, l'ancien moteur (lieux/adresses/POI/couleurs/tracés/marche) est supprimé, seuls les tracés pfaedle restent */
          const keepPf = prev.sizes?.pfaedle; await removeCountry(B, cc);
          index.countries[cc] = { at: new Date().toISOString(), types: ['pfaedle'], sizes: keepPf ? { pfaedle: keepPf } : {}, regs: [], eng: 0 };
          console.log(`${cc} : seul pfaedle coché, ancien moteur supprimé de R2`); }
        await saveIndex(cc); /* v505 */
        st.done.push(cc); st.cpct = 100;
      } catch (e) { console.error(`${cc} pfaedle : ${e.message}`); st.errors[cc] = 'pfaedle : ' + e.message; } /* v507 : erreur du pays seul */
      if (existsSync(`/tmp/geo-${cc}.osm.pbf`)) rmSync(`/tmp/geo-${cc}.osm.pbf`);
      continue; /* v507 : pays suivant, même après un refus Geofabrik */
    }
    try {
      walkStops = []; // arrêts du pays en cours, collectés par osm()
      let colors = 0; colorsB = 0; colorRows = null; shapeRows = null; walkData = null;
      /* v424 : collecte en parallèle (téléchargement carte, swisstopo, lieux/POI, couleurs
         = scans osmium indépendants sur des cœurs distincts) au lieu de tout en série */
      const needPbf = ['places','poi','stops','colors','shapes','pfaedle','walk'].some((t) => TYPES.has(t)) || (TYPES.has('addr') && cc !== 'CH' && cc !== 'LI');
      const dlP = needPbf ? pbf(cc, `/tmp/geo-${cc}.osm.pbf`).catch(() => {}) : null; if (dlP) dlP.catch(() => {});
      /* v505 : filtrage voies lancé dès le téléchargement, pendant la collecte */
      const routesShared = (TYPES.has('shapes') || TYPES.has('walk'))
        ? routesFile(cc).catch((e) => { console.error(`${cc} : extrait voies impossible (${e.message}), extrait complet utilisé`); return `/tmp/geo-${cc}.osm.pbf`; })
        : null; if (routesShared) routesShared.catch(() => {});
      /* v502 : pré-téléchargement du pays suivant pendant les étapes CPU du pays
         en cours (téléchargement = réseau, collecte/OSRM/marche = CPU). Borné en
         taille estimée (disque du runner) ; un refus Geofabrik en préchargement
         est relancé tel quel à l'arrivée sur ce pays (v507 : ce pays seul en erreur). */
      const kickPrefetch = () => { const nx = list[list.indexOf(cc) + 1];
        if (nx && nx !== 'EU' && GEOFABRIK[nx] && (PBF_GO[nx] || 9) <= 1.5 && (PBF_GO[cc] || 0) + (PBF_GO[nx] || 0) <= 2.2
          && !existsSync(`/tmp/geo-${nx}.osm.pbf`) && !prefetchP.has(nx)) {
          console.log(`${nx} : pré-téléchargement de l'extrait pendant ${cc}`);
          const p = download(pbfUrls(nx), `/tmp/geo-${nx}.osm.pbf`, { quiet: true }); p.catch(() => {}); prefetchP.set(nx, p); } };
      if (dlP) dlP.then(kickPrefetch); else kickPrefetch();
      let shapes = null, walk = null, pfaedle = null;
      let collectDone; const collectP = new Promise((r) => { collectDone = r; });
      const ensurePbf = async () => { if (TYPES.has('walk') || TYPES.has('shapes') || TYPES.has('pfaedle')) await pbf(cc, `/tmp/geo-${cc}.osm.pbf`); };
      const shapesRun = async () => { if (TYPES.has('shapes')) {
        const { buildShapes } = await import('./osrm.mjs');
        const feeds = (await getConfig(env)).filter((f) => f.kind === 'static' && String(f.country || '').toUpperCase() === cc);
        try { await ensurePbf(); const rf = routesShared ? await routesShared : `/tmp/geo-${cc}.osm.pbf`;
          shapes = await buildShapes(B, feeds, cc, (p, w) => PROG(p, w), existsSync(rf) ? rf : ''); shapeRows = shapes?.rows || null; }
        catch (e) { console.error(`${cc} tracés : ${e.message}`); st.errors[cc] = 'tracés : ' + e.message; failed.add('shapes'); }
      } };
      let shapesP;
      const walkRun = async () => { const W = await import('./walk.mjs');
        if (TYPES.has('walk')) {
          const stopsP = Promise.all([shapesP, collectP]).then(() => { const s = [...walkStops]; for (const p of places.values()) if (p[6] === 's') s.push([p[3], p[2]]); if (shapes?.stops) for (const x of shapes.stops) s.push(x); return s; });
          try { await ensurePbf(); const rf = routesShared ? await routesShared : `/tmp/geo-${cc}.osm.pbf`;
            walk = await W.buildWalk(B, cc, rf, (p, w) => PROG(p, w), stopsP); walkData = walk ? { ways: walk.ways, elev: walk.elev } : null; }
          catch (e) { console.error(`${cc} chemins à pied : ${e.message}`); st.errors[cc] = 'chemins à pied : ' + e.message; failed.add('walk'); } } };
      const pfaedleRun = async () => { if (TYPES.has('pfaedle')) { try { const { buildPfaedle } = await import('./pfaedle.mjs');
        const feeds = (await getConfig(env)).filter((f) => f.kind === 'static' && String(f.country || '').toUpperCase() === cc);
        await ensurePbf();
        pfaedle = await buildPfaedle(B, feeds, cc, `/tmp/geo-${cc}.osm.pbf`, (p, w) => PROG(p, w)); }
        catch (e) { console.error(`${cc} pfaedle : ${e.message}`); st.errors[cc] = 'pfaedle : ' + e.message; failed.add('pfaedle'); } } };
      /* v502 : recouvrement collecte + tracés + marche + pfaedle pour les extraits
         <= ~650 Mo estimés (Suisse incluse) : avant, tout attendait la fin de la
         collecte. Au-delà, série comme avant (mémoire runner, v487/#623). */
      const overlap = (PBF_GO[cc] || 9) <= 0.65;
      let early = null;
      if (overlap) { shapesP = shapesRun(); early = Promise.all([shapesP, walkRun(), pfaedleRun()]); early.catch(() => {}); }
      const collect = [];
      if ((cc === 'CH' || cc === 'LI') && TYPES.has('addr')) collect.push(swisstopo(cc, cc === 'CH' ? SWISSTOPO_CSV : SWISSTOPO_LI));
      collect.push(osm(cc, !(cc === 'CH' || cc === 'LI')));
      if (TYPES.has('colors')) collect.push(osmColors(cc).then((n) => { colors = n; }));
      try { await Promise.all(collect); } finally { collectDone(); }
      filtP.delete(cc); if (existsSync(`/tmp/geo-${cc}-f.osm.pbf`)) rmSync(`/tmp/geo-${cc}-f.osm.pbf`); /* v425 : fichier filtré partagé, supprimé une fois la collecte finie */
      console.log(`${cc} : collecte en ${Math.round((Date.now() - ccT0) / 1000)} s, tas ${Math.round(process.memoryUsage().heapUsed / 1048576)} Mo`); /* v490 */
      if (early) { await status(`${cc} : tracés des lignes et chemins à pied`, cc); await early; }
      else {
        await ensurePbf();
        await pfaedleRun();
        const pbfBytes = existsSync(`/tmp/geo-${cc}.osm.pbf`) ? statSync(`/tmp/geo-${cc}.osm.pbf`).size : 0;
        if (pbfBytes > 600e6) { shapesP = shapesRun(); await shapesP; await walkRun(); }
        else { shapesP = shapesRun(); await Promise.all([shapesP, walkRun()]); }
      }
      if (existsSync(`/tmp/geo-${cc}.osm.pbf`)) rmSync(`/tmp/geo-${cc}.osm.pbf`);
      routesP.delete(cc); if (existsSync(`/tmp/geo-${cc}-routes.osm.pbf`)) rmSync(`/tmp/geo-${cc}-routes.osm.pbf`); /* v505 */
      /* v429 : contrôles AVANT toute écriture. Avant, writeCountry tournait même
         avec un type en échec : le moteur était réécrit sans tracés/marche et les
         anciens fichiers supprimés (Suisse 3 209 octets le 24.12 à 03 h 40).
         Maintenant : type coché en échec, à 0 (v396) ou en chute de plus de
         moitié par rapport au publié = rien n'est écrasé, l'ancien moteur et
         l'entrée d'index restent, erreur visible, reprise au prochain lancement
         (empreinte fp non enregistrée). */
      const prev = index.countries[cc] || {}, cnt0 = { p: 0, o: 0, s: 0 };
      for (const p of places.values()) if (cnt0[p[6]] != null) cnt0[p[6]]++;
      const zero = [['places', cnt0.p], ['addr', streets.size], ['poi', cnt0.o], ['stops', cnt0.s], ['colors', colors], ['shapes', shapes?.segs || 0], ['walk', walk?.tiles || 0], ['pfaedle', pfaedle?.count || 0]].filter(([t, n]) => TYPES.has(t) && !n && !failed.has(t)).map(([t]) => t);
      if (zero.length) { zero.forEach((t) => failed.add(t)); const m = 'aucun résultat pour : ' + zero.join(', ') + (zero.some((t) => t === 'shapes' || t === 'pfaedle') ? ' (horaire GTFS du pays installé ?)' : ''); console.error(cc + ' : ' + m); st.errors[cc] = (st.errors[cc] ? st.errors[cc] + ' ; ' : '') + m; }
      const drop = [['places', cnt0.p, prev.places], ['addr', streets.size, prev.streets], ['poi', cnt0.o, prev.poi], ['stops', cnt0.s, prev.stops], ['colors', colors, prev.colors], ['shapes', shapes?.segs || 0, prev.shapes], ['walk', walk?.tiles || 0, prev.walk]]
        .filter(([t, n, old]) => TYPES.has(t) && old > 0 && n < old / 2 && !failed.has(t));
      if (drop.length) { drop.forEach(([t]) => failed.add(t)); const m = 'résultat incomplet : ' + drop.map(([t, n, old]) => `${t} ${n} contre ${old} avant`).join(', '); console.error(cc + ' : ' + m); st.errors[cc] = (st.errors[cc] ? st.errors[cc] + ' ; ' : '') + m; }
      /* v430 : garde par type coché, indépendante du compteur publié (qui peut
         lui-même être le résultat quasi vide, marche Suisse 3 le 24.12) :
         tracés OSRM au moins la moitié des tronçons lus, marche au moins
         1/1000 des tronçons exportés. Zéro et chute > moitié par type
         ci-dessus couvrent lieux/adresses/POI/arrêts/couleurs. */
      const ratio = [['shapes', shapes?.segs || 0, shapes?.total || 0, 2], ['walk', walk?.tiles || 0, walk?.read || 0, 1000]]
        .filter(([t, n, tot, div]) => TYPES.has(t) && tot > 1000 && n < tot / div && !failed.has(t));
      if (ratio.length) { ratio.forEach(([t]) => failed.add(t)); const m = 'résultat quasi vide : ' + ratio.map(([t, n, tot]) => `${t} ${n}/${tot}`).join(', '); console.error(cc + ' : ' + m); st.errors[cc] = (st.errors[cc] ? st.errors[cc] + ' ; ' : '') + m; }
      if (pfaedle?.fails?.length) { failed.add('pfaedle'); st.errors[cc] = (st.errors[cc] ? st.errors[cc] + ' ; ' : '') + 'pfaedle incomplet : ' + pfaedle.fails.join(' ; '); }
      if (failed.size) { const m = (prev.eng ? 'ancien moteur conservé' : 'rien écrit (pas encore de moteur pour ce pays)') + ', relance « Mettre à jour »'; /* v450 : Andorre sans moteur, l'ancien message disait « conservé » à tort */ console.error(`${cc} : échec (${[...failed].join(', ')}), ${m}`);
        st.errors[cc] = (st.errors[cc] ? st.errors[cc] + ' ; ' : '') + m;
        streets.clear(); places.clear(); filtP.delete(cc); if (existsSync(`/tmp/geo-${cc}-f.osm.pbf`)) rmSync(`/tmp/geo-${cc}-f.osm.pbf`);
        continue; }
      PROG(90, 'écriture des fichiers de recherche'); await status(`${cc} : écriture des fichiers de recherche`, cc);
      walkStops = []; const wc = await writeCountry(B, cc, prev); geoDirty = true;
      /* v506 : compteurs capturés AVANT libération mémoire. Avant, shapes/walk
         étaient mis à null ici puis relus pour l'entrée d'index ci-dessous :
         shapes:0, walk:0 publiés malgré les sections présentes, et le téléphone
         excluait le pays du routage piéton (marches droites, Cornavin 27.12).
         Les tailles shapes/walk de sizes disparaissaient de même. */
      const shapeSegs = shapes?.segs || 0, shapeBytes = shapes?.bytes || 0, walkTiles = walk?.tiles || 0, walkBytes = walk?.bytes || 0;
      shapes = null; walk = null; shapeRows = null; walkData = null; /* v490 : rien gardé pour le pays suivant */
      wc.types = [...TYPES].filter((t) => !failed.has(t));
      const pfRemove = !TYPES.has('pfaedle') && (explicit.has(cc) || ((cfg.remove || {})[cc] || []).includes('pfaedle') || ((index.countries[cc]?.euTypes || []).includes('pfaedle') && !euExtra.includes('pfaedle'))); /* v437 : pays coché individuellement et pfaedle décoché = suppression, sans dépendre du drapeau remove */
      const pfKeep = !TYPES.has('pfaedle') && (index.countries[cc]?.types || []).includes('pfaedle') && !pfRemove; if (pfKeep) wc.types.push('pfaedle'); /* v423 : tracés existants conservés seulement hors décochage explicite */
      index.countries[cc] = { ...wc, ...(euActive ? { eu: true, euSig, euTypes: euExtra } : {}), /* v437 : types Europe ayant préparé ce pays, pour savoir quoi retirer au décochage */ ...(fp && !failed.size ? { fp } : {}), colors, shapes: shapeSegs, walk: walkTiles, sizes: { ...(wc.sizes || {}), ...(colorsB ? { colors: colorsB } : {}), ...(shapeBytes ? { shapes: shapeBytes } : {}), ...(pfaedle?.bytes ? { pfaedle: pfaedle.bytes } : ((TYPES.has('pfaedle') || pfKeep) && index.countries[cc]?.sizes?.pfaedle ? { pfaedle: index.countries[cc].sizes.pfaedle } : {})), ...(walkBytes ? { walk: walkBytes } : {}) }, source: (cc === 'CH' || cc === 'LI') && TYPES.has('addr') ? 'swisstopo + OpenStreetMap' : 'OpenStreetMap' };
      await saveIndex(cc); /* v505 */
      /* v429 : suppressions seulement maintenant que le nouveau moteur est publié */
      { const ks = [`geo/${cc}/sh/manifest.json`]; for (let x = 0; x < 256; x++) ks.push(`geo/${cc}/sh/${x.toString(16).padStart(2, '0')}.json`); await B.delete(ks).catch(() => {}); }
      if (!TYPES.has('walk')) { const W = await import('./walk.mjs'); await W.removeWalk(B, cc).catch(() => {}); }
      if (pfRemove) await removePrefix(B, `geo/${cc}/pfaedle/`).catch(() => {}); /* v437 : décochage explicite (v423) ou pays individuel sans pfaedle */
      console.log(`${cc} : indexation totale ${Math.round((Date.now() - ccT0) / 1000)} s`); /* v424 : durées par pays dans le journal du run */
      st.done.push(cc); st.cpct = 100;
    } catch (e) { const why = e.cause?.code || e.cause?.message || ''; const msg = (st.cstep ? st.cstep + ' : ' : '') + e.message + (why ? ' (' + why + ')' : '') + (index.countries[cc]?.eng ? ' — ancien moteur conservé' : ''); /* v429 */ console.error(`${cc} : ${msg}`, e); st.errors[cc] = msg; streets.clear(); places.clear(); filtP.delete(cc); if (existsSync(`/tmp/geo-${cc}.osm.pbf`)) rmSync(`/tmp/geo-${cc}.osm.pbf`); if (existsSync(`/tmp/geo-${cc}-f.osm.pbf`)) rmSync(`/tmp/geo-${cc}-f.osm.pbf`);
      /* v507 : pas d'arrêt du run, le pays suivant est traité normalement */ }
  }
  if (FINAL) { /* v505 : fusion des fragments pays (run courant seulement) */
    const stopped = JSON.parse((await env.CFG.get('geo_stop').catch(() => 'false')) || 'false') === true;
    for (const cc of list) {
      const frag = JSON.parse((await env.CFG.get(`geo_frag_${cc}`).catch(() => null)) || 'null');
      const sf = JSON.parse((await env.CFG.get(`geo_status_${cc}`).catch(() => null)) || 'null');
      if (sf && (!RUNID || sf.run === RUNID) && sf.items?.[cc]) st.items[cc] = sf.items[cc];
      if (!frag || (RUNID && frag.run !== RUNID)) {
        if (!stopped) st.errors[cc] = 'job pays absent ou interrompu, ancien moteur conservé';
        continue; }
      if (frag.entry) index.countries[cc] = frag.entry; else delete index.countries[cc];
      if (frag.dirty) geoDirty = true; /* v505 : tout sauté = aucune réécriture, comme avant */
      if (frag.done || (frag.entry && !frag.error)) st.done.push(cc);
      if (frag.error) st.errors[cc] = frag.error;
      /* v507 : un fragment en erreur (refus Geofabrik) ne bloque ni la fusion ni la publication */
      for (const x of frag.euSkipped || []) if (!euSkipped.includes(x)) euSkipped.push(x);
    }
    if (euActive) euPending.push(...euCountries.filter((c) => list.includes(c) && !st.done.includes(c) && !st.errors[c]));
    console.log(`Fusion Adresses & lieux : ${st.done.length}/${list.length} pays terminés${stopped ? ' (arrêt demandé)' : ''}`);
  }
  if (euActive && !ONE) { const failedCC = euCountries.filter((c) => st.errors[c]);
    index.countries.EU = { ...(index.countries.EU || {}), at: new Date().toISOString(), types: euTypes, pending: euPending, skipped: euSkipped, euDone: euCountries.filter((c) => st.done.includes(c)).length, euTotal: euCountries.length };
    if (euPending.length || failedCC.length || euSkipped.length) st.errors.EU = [euPending.length ? `Europe : reste ${euPending.length} pays à reprendre (relance Europe)` : '', failedCC.length ? 'échecs : ' + failedCC.join(', ') : '', euSkipped.length ? 'tracés sans horaire GTFS : ' + euSkipped.join(', ') : ''].filter(Boolean).join(' ; ');
    console.log(`Europe : ${index.countries.EU.euDone}/${euCountries.length} pays, reste ${euPending.length}, échecs ${failedCC.length}, tracés sautés ${euSkipped.length}`); }
  if (ONE) { await writeFrag(ONE); } /* v505 : fragment final (done/erreur), fusion par le job final */
  else if (geoDirty) { await B.put('geo/index.json', await gzipA(JSON.stringify(index)), { httpMetadata: { contentType: 'application/json', contentEncoding: 'br', cacheControl: 'no-cache' } });
    await cleanOrphans(env, console.log).catch((e) => console.warn('Nettoyage R2 : ' + e.message)); }
  else console.log('Adresses & lieux : tout déjà installé, aucun fichier réécrit, aucun nettoyage repassé'); /* v447 */
  if (!ONE && geoDirty && st.done?.length) await env.CFG.put('pub_pending', '1') /* v447 */.catch(() => {}); /* v335 : idem adresses & lieux */
  for (const cc of list) { const x = index.countries[cc], err = st.errors[cc], done = st.done.includes(cc);
    geoItem(cc, { state: err && !done ? 'error' : done ? 'done' : 'queued', pct: done ? 100 : (st.items[cc]?.pct || 0), step: err && !done ? 'Erreur' : done ? 'Terminé' : 'À reprendre', endedAt: Date.now(), size: x ? Object.values(x.sizes || {}).reduce((a, v) => a + (+v || 0), 0) || x.eng || x.bytes || null : null, types: x?.types || st.items[cc]?.types || [], typePct: Object.fromEntries((x?.types || st.items[cc]?.types || []).map((t) => [t, done && !err ? 100 : (st.items[cc]?.typePct?.[t] || 0)])) }); } /* v445 */
  st.running = false; st.endedAt = new Date().toISOString(); await status('terminé'); /* v507 */
  if (!ONE) await env.CFG.put('geo_stop', 'false'); /* v505 */
  /* v507 : job geo/final en succès même si un pays a échoué (erreur visible par pays) : la publication suit */
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { r2Buckets } = await import('./r2.mjs');
  main(await r2Buckets()).catch((e) => { console.error(e); process.exit(1); });
}
export const _test = { addAddr, addPlace, writeCountry, lv95, setTypes: (t) => { TYPES = new Set(t); } }; /* v429 : setTypes pour tester la garde anti-écrasement */
