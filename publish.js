// Publication des fichiers publics lus directement par l'app sur R2 (aucun Worker).
// Utilisé par GitHub Actions (indexation, adresses, temps réel) et par la page Sources
// après une modification de configuration. env = { BUCKET (routé privé/public), CFG }.
import { getConfig, getStatus, getIdxMeta, setIdxMeta } from './refresh.js'; /* v384 : meta partagés */

// Décompresse si besoin (gzip/Brotli) puis lit le JSON. Sous Node, le client R2 décompresse déjà.
export async function gunzipJson(o) {
  let u = new Uint8Array(await o.arrayBuffer());
  const enc = o.httpMetadata?.contentEncoding;
  /* v317 : le client R2 (indexer/r2.mjs) décompresse déjà le corps Brotli/gzip mais garde
     l'en-tête contentEncoding d'origine. Un JSON déjà en clair (commence par { ou [) ne doit
     pas être décompressé une seconde fois : c'est ce qui faisait échouer la lecture du
     manifeste geo (br) et retomber publishPub sur l'ancien manifeste sans régions,
     donc aucun fichier pub/region/*.bin créé malgré l'indexation #476 réussie. */
  if (u[0] === 0x7b || u[0] === 0x5b) { /* déjà en clair */ }
  else if (u[0] === 0x1f && u[1] === 0x8b) u = await decompress(u, 'gzip');
  else if (enc === 'br' || u.length) u = await decompress(u, 'brotli');
  return JSON.parse(new TextDecoder().decode(u));
}
async function decompress(u, format) {
  try {
    return new Uint8Array(await new Response(new Blob([u]).stream().pipeThrough(new DecompressionStream(format))).arrayBuffer());
  } catch (e) {
    // Node sans DecompressionStream Brotli : module natif, asynchrone (v384)
    const zlib = await import('node:zlib');
    const fn = format === 'brotli' ? zlib.brotliDecompress : zlib.gunzip;
    return new Uint8Array(await new Promise((res, rej) => fn(u, (err, b) => (err ? rej(err) : res(b)))));
  }
}

/* v415 : tout JSON publié en Brotli 11 sous Node/GitHub (mesuré le 2026-12-23 :
   recherche arrêts groupée 28 012 572 octets en clair, 9 345 592 gzip,
   6 767 084 Brotli 11, soit -27,6 %). Repli gzip seulement dans le Worker,
   où CompressionStream ne connaît que gzip/deflate et node:zlib est absent :
   impossibilité prouvée, le téléphone décode les deux (r2json). */
async function packJson(body) {
  const plain = typeof body === 'string' ? new TextEncoder().encode(body) : body;
  try { const zlib = await import('node:zlib');
    const b = await new Promise((res, rej) => zlib.brotliCompress(plain, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 11, [zlib.constants.BROTLI_PARAM_LGWIN]: 24, [zlib.constants.BROTLI_PARAM_SIZE_HINT]: plain.length } }, (e, x) => e ? rej(e) : res(x)));
    return { b: new Uint8Array(b.buffer, b.byteOffset, b.length), enc: 'br' };
  } catch { return { b: new Uint8Array(await new Response(new Blob([plain]).stream().pipeThrough(new CompressionStream('gzip'))).arrayBuffer()), enc: 'gzip' }; }
}
const putJson = async (env, k, body, cache = 'public, max-age=30') => { const p = await packJson(body);
  await env.BUCKET.put(k, p.b, { httpMetadata: { contentType: 'application/json', contentEncoding: p.enc, cacheControl: cache } }); return p; };
/* v447 : fichier déjà publié à l'identique = saut immédiat, ni recompression
   Brotli 11 ni réécriture R2. Empreinte du contenu en clair gardée dans
   cfg/pub_file_hashes, existence vérifiée par head. */
const sha256Hex = async (u) => [...new Uint8Array(await crypto.subtle.digest('SHA-256', u))].map((x) => x.toString(16).padStart(2, '0')).join('');
async function putJsonIfChanged(env, k, body) {
  const plain = typeof body === 'string' ? new TextEncoder().encode(body) : body;
  const hash = await sha256Hex(plain);
  if (!env._pubHashes) env._pubHashes = JSON.parse((await env.CFG.get('pub_file_hashes').catch(() => null)) || '{}');
  if (env._pubHashes[k] === hash && await env.BUCKET.head(k).catch(() => null)) { console.log(`publication : ${k} déjà installé, sauté`); return { skipped: true }; }
  const p = await putJson(env, k, plain);
  env._pubHashes[k] = hash; env._pubHashesDirty = true;
  return p;
}
async function flushPubHashes(env) { if (env._pubHashesDirty) { await env.CFG.put('pub_file_hashes', JSON.stringify(env._pubHashes)).catch(() => {}); env._pubHashesDirty = false; } }

// Rattrapage des moteurs combinés par période, sans réindexation complète.
// Les index publiés avant le fichier combiné (meta.rtPacks sans « one ») obligent le téléphone
// à lire le moteur en 4 plages (base, courses communes, calendrier, période). Ici on fabrique
// les fichiers combinés à partir des morceaux déjà dans R2, concaténés tels quels avec la même
// empreinte que l'indexeur, et on les annonce dans meta.json : le téléphone les lira ensuite en
// UNE seule demande directe sur R2. Idempotent. Lancé à chaque publication (GitHub ou Sources).
async function hashOf(u) {
  const pre = new TextEncoder().encode('gz7|'), all = new Uint8Array(pre.length + u.length);
  all.set(pre); all.set(u, pre.length);
  const d = new Uint8Array(await crypto.subtle.digest('SHA-1', all));
  return [...d.slice(0, 8)].map((x) => x.toString(16).padStart(2, '0')).join('');
}
async function sliceOf(env, key, [off, len]) {
  const o = await env.BUCKET.get(key, { range: { offset: off, length: len } });
  if (!o) throw new Error('morceau absent : ' + key + ' @' + off);
  let u = new Uint8Array(await o.arrayBuffer());
  if (u.length > len && off + len <= u.length) u = u.subarray(off, off + len); // plage ignorée par le lecteur : on découpe
  if (u.length !== len) throw new Error('morceau tronqué : ' + key + ' @' + off + ' (' + u.length + '/' + len + ')');
  return u;
}
/* v381 : au plus n tâches à la fois, ordre des résultats gardé */
async function poolP(items, n, fn) {
  const out = new Array(items.length); let nx = 0;
  await Promise.all([...Array(Math.min(n, items.length || 1))].map(async () => { while (nx < items.length) { const i = nx++; out[i] = await fn(items[i], i); } }));
  return out;
}
const headTag = async (env, k) => { const h = await env.BUCKET.head(k).catch(() => null); return h ? (h.httpEtag || '') + ':' + (h.size || 0) : '-'; };

export async function combineEngines(env, headOf = null) {
  /* v385 : SUPPRIMÉ. Le rattrapage des moteurs combinés recréait un fichier par
     pack régional et par semaine (Suisse mesurée le 2026-12-22 : 70 packs,
     15 avec combiné, donc 55 x 26 = 1 430 fichiers à relire par plages,
     hacher, vérifier et écrire ; Allemagne/Suède bien plus). C'est lui qui
     dépassait le timeout de 30 min des runs #516/#517, et comme combine_done
     et pub_sig ne sont écrits qu'à la fin, chaque run repartait de zéro.
     Il contredisait aussi la v377 (plus de fichiers combinés dupliquant le
     commun) : le téléphone lit base/commun/calendrier/semaine par plages
     Range dans le fichier unique, gardés en cache. Les anciens "one" déjà
     publiés restent lisibles, aucun nouveau n'est fabriqué. */
  return { made: 0, metas: 0 };
}

// Copie publique de la liste des sources (sans clés ni en-têtes privés), de la liste des fichiers de
// recherche, et du fichier de démarrage groupé pub/start.json : il réunit en UN fichier du compartiment
// public tous les petits fichiers lus à l'ouverture (listes, meta.json et fichiers de recherche de chaque
// source, index des pays, manifestes adresses & lieux, couleurs Europe). L'app le lit directement sur R2,
// en une seule demande. Écrits seulement quand quelque chose a changé (empreintes vérifiées par head).
export async function publishPub(env) {
  const T0 = Date.now(); const lap = (n) => console.log(`publication : ${n} (${((Date.now()-T0)/1000).toFixed(1)} s)`); /* v385 : durées par phase dans le journal */
  const pp = (pct, step) => env.onProgress && env.onProgress(pct, step).catch(() => {}); await pp(2, 'Publication : vérification des empreintes');
  const [cfg, st] = await Promise.all([getConfig(env), getStatus(env)]);
  const feedsArr = cfg.map(({ auth, headers, ...f }) => f);
  /* v351 : régions dont le fichier régional existe vraiment sur R2, listées dans
     pub/search.json. Les bbox des flux sont fausses (arrêts aberrants : Allemagne
     longitude -25 à 159, Suisse latitude 42,7 à 53,6 mesurées le 2026-12-21), donc
     le téléphone croyait Genève dans 5 pays et demandait 5 fichiers régionaux,
     4 en 404, à chaque ouverture. Avec regs, il ne demande que les fichiers publiés.
     Une lecture de liste par publication, aucun appel en plus pour le téléphone. */
  const regsByCc = {}; const binSizes = {}; /* v420 : tailles réelles des groupés (list R2, aucun appel téléphone) pour choisir pays ou régions */
  const pubKeys = []; /* v437 : tous les groupés présents, pour supprimer ceux des pays/régions retirés (les 777 Mo « Autre ») */
  try {
    let cursor;
    do {
      const l = await env.BUCKET.list({ prefix: 'pub/region/', cursor, limit: 1000 });
      for (const o of l.objects || []) {
        const m = /^pub\/region\/([A-Z]{2})_(-?\d+_-?\d+)\.bin$/.exec(o.key);
        pubKeys.push(o.key);
        if (m) { (regsByCc[m[1]] = regsByCc[m[1]] || []).push(m[2]); (binSizes[m[1]] = binSizes[m[1]] || { r: {} }).r[m[2]] = o.size || 0; }
      }
      cursor = l.truncated ? l.cursor : null;
    } while (cursor);
  } catch (e) { console.warn('publication : liste des régions impossible : ' + e.message); }
  try { let cursor; do { const l = await env.BUCKET.list({ prefix: 'pub/country/', cursor, limit: 1000 });
    for (const o of l.objects || []) { pubKeys.push(o.key); const m = /^pub\/country\/([A-Z]{2})-common\.bin$/.exec(o.key); /* v439 */
      if (m) (binSizes[m[1]] = binSizes[m[1]] || { r: {} }).c = o.size || 0; }
    cursor = l.truncated ? l.cursor : null; } while (cursor); } catch {}
  const feeds = JSON.stringify(feedsArr);
  /* v381 : signature calculée sur les empreintes (head) AVANT de relire les meta.
     Rien n'a changé = publication terminée en quelques head, sans relire aucun meta
     ni réécrire aucun fichier pays/région. Seuls les meta modifiés sont relus ensuite. */
  const statics = cfg.filter((f) => f.kind === 'static');
  const ccOf = (f) => String(f.country || '').toUpperCase();
  const headKeys = [...statics.map((f) => `idx/${f.id}/meta.json`), 'geo/index.json', 'geo/EU/colors.json', /* v411 : couleurs Europe dans le groupé, signature suit leur fichier */
    ...[...new Set(statics.map(ccOf).filter((c) => /^[A-Z]{2}$/.test(c)))].map((cc) => `geo/${cc}/manifest.json`),
    ...statics.filter((f) => /^[A-Z]{2}$/.test(ccOf(f))).map((f) => `geo/${ccOf(f)}/pfaedle/${f.id}/shapes-index.json.br`)];
  const gsetSig = JSON.parse((await env.CFG.get('settings').catch(() => null)) || '{}');
  const sigOf = (heads) => 'v501|' /* v501 : bundle régions canonique, copies geo/o et pub/region supprimées automatiquement à la publication */ + '|' + 'v455|' /* v455 : bundle régions Range multiple + positions search */ + '|' + 'v447|' /* v447 : déjà installé sauté par fichier, aucun repassage */ + '|' + 'v444|' /* v444 : garde couleurs pays dans le commun */ + '|' + 'v441|' /* v441 : suppression groupés vérifiée par relecture, signature non enregistrée si reste */ + '|' + 'v440|' /* v440 : réécriture régions geo seules forcée, anciens groupés écrasés, cache stockage invalidé, tailles search réelles */ + '|' + 'v439|' /* v439 : commun pays une fois, régions geo seules, anciens groupés pays supprimés (948 Mo pub/ mesurés le 24.12 : CH régions 549 Mo + CZ 340 Mo + pays 55 Mo) */ + '|' + 'v437|' /* v437 : groupés des pays/régions retirés supprimés, couleurs Europe seulement si cochées */ + '|' + 'v425|' /* v425 : accélération OSM (filtre unique, OSRM parallèle) */ /* v420 : régions gardées (Chris), tailles groupés publiées dans pub/search.json pour choix pays/régions sans appel */ /* v417 : bouton publication manuelle Sources + lancement automatique si signature publiée différente (Chris, remplace la suppression v380) ; v415 : JSON publiés en Brotli 11 (recherche arrêts, start, pays, listes) ; v414 : tout Adresses & lieux, tout Europe, horaires de la semaine courante ET calendrier dans le groupé ; moteur base/commun séparé en Range, aucune duplication du moteur dans les régions */ + '|' + [feeds, JSON.stringify(statics.map((f) => [f.id, st[f.id]?.search || 0, st[f.id]?.at || ''])), JSON.stringify(regsByCc), 'map:' + (gsetSig.showMapBtn !== false), ...heads].join('|').split('').reduce((h, c) => (Math.imul(h, 31) + c.charCodeAt(0)) | 0, 0) + ':' + feeds.length;
  let heads = await poolP(headKeys, 16, async (k) => k + '=' + (await headTag(env, k))); /* v384 : pool empreintes 16 */
  let sig = sigOf(heads);
  if ((await env.CFG.get('pub_sig')) === sig) {
    /* v384 : rien de modifié = aucun manifeste relu. La signature couvre déjà les
       empreintes des manifestes et la liste des fichiers régionaux présents :
       si une région disparaissait ou un manifeste changeait, elle différerait.
       Seul pub/country/<cc>.bin n'y figure pas : on vérifie son existence par
       head, plus les régions attendues connues de pub_bin_sigs (format v384). */
    let missing = 0;
    const binSigs0 = JSON.parse((await env.CFG.get('pub_bin_sigs').catch(() => null)) || '{}');
    const ccsCheck = [...new Set([...Object.keys(regsByCc), ...Object.keys(binSigs0)])];
    await poolP(ccsCheck, 8, async (cc) => {
      const entry = binSigs0[cc], expected = entry && typeof entry === 'object' ? entry.regs || [] : null;
      if (expected?.length && !(await env.BUCKET.head(`pub/country/${cc}-regions.bin`).catch(() => null))) missing++; /* v501 : bundle canonique, plus de fichiers régions individuels à contrôler */
      if (!(await env.BUCKET.head(`pub/country/${cc}-common.bin`).catch(() => null))) missing++; /* v439 : commun pays toujours attendu */
    });
    if (!(await env.BUCKET.head('pub/stops.json').catch(() => null))) missing++;
    if (!missing) { await pp(100, 'Publication : rien de modifié'); console.log('publication : rien de modifié, aucun meta ni manifeste relu, aucun fichier réécrit'); return false; }
    console.warn(`publication : ${missing} fichier(s) pays/région manquant(s) malgré signature à jour, republication`);
  }
  let combineOk = true;
  lap('empreintes vérifiées, ' + headKeys.length + ' head'); await pp(15, 'Publication : listes'); const comb = await combineEngines(env, new Map(heads.map((h) => { const i = h.lastIndexOf('='); return [h.slice(0, i), h.slice(i + 1)]; }))).catch((e) => { combineOk = false; console.warn('moteurs combinés : ' + e.message); return { made: 0, metas: 0 }; });
  if (comb.metas) { /* meta réécrits par le rattrapage : signature recalculée sur les nouvelles empreintes */
    heads = await poolP(headKeys, 16, async (k) => k + '=' + (await headTag(env, k)));
    sig = sigOf(heads);
  }
  /* v381 : chaque meta lu une seule fois (4 à la fois), réutilisé pour la liste de
     recherche (bbox) et pour le groupé, au lieu de deux lectures dont une en série. */
  const metaById = new Map(); let metaDone = 0;
  await poolP(statics, 12, async (f) => { /* v384 : pool meta 12, meta partagés (combine les a souvent déjà lus) */
    await pp(25 + Math.round((metaDone / Math.max(1, statics.length)) * 35), 'Publication : lecture des meta ' + metaDone + '/' + statics.length); metaDone++;
    metaById.set(f.id, await getIdxMeta(env, f.id));
  });
  lap('meta lus : ' + statics.length); const searchArr = [];
  for (const f of statics.filter((x) => st[x.id]?.search)) {
    searchArr.push({ id: f.id, c: f.country || '', n: st[f.id].search, at: st[f.id].at, bbox: metaById.get(f.id)?.bbox || null, regs: regsByCc[String(f.country || '').toUpperCase()] || [], bin: binSizes[String(f.country || '').toUpperCase()] || null }); /* v420 */
  }
  const search = JSON.stringify(searchArr);
  // Recherche d'arrêts : fichiers individuels en Brotli 11 (v415, gzip avant),
  // lus par le téléphone seulement à la première recherche, en repli du groupé.
  await poolP(cfg.filter((f) => f.kind === 'static' && st[f.id]?.search), 8, async (f) => { /* v384 */
    const k = `idx/${f.id}/search.json`;
    try {
      const h = await env.BUCKET.head(k).catch(() => null);
      if (!h || h.httpMetadata?.contentEncoding === 'br') return; /* v415 : déjà Brotli 11, rien à refaire */
      const o = await env.BUCKET.get(k).catch(() => null);
      const j = o ? await gunzipJson(o).catch(() => null) : null;
      if (!j) return;
      await putJson(env, k, JSON.stringify(j));
    } catch (e) { console.warn('search Brotli ' + f.id + ' : ' + e.message); }
  });
  /* v389 : recherche d'arrêts de TOUTES les sources installées en un seul
     fichier groupé, téléchargé par le téléphone à la première recherche
     seulement (1 appel au lieu d'un par source). Jamais d'écrasement par un
     groupé incomplet : si un fichier source est illisible, l'ancien groupé
     est gardé et la signature n'est pas enregistrée. */
  let stopsIncomplete = false;
  try {
    const srcs = cfg.filter((f) => f.kind === 'static' && st[f.id]?.search);
    /* v447 : entrées recherche inchangées (head de chaque source) = groupé
       arrêts déjà installé, aucun fichier source relu. */
    const searchHeads = await poolP(srcs, 16, async (f) => f.id + '=' + (await headTag(env, `idx/${f.id}/search.json`)));
    const stopsInputSig = await sha256Hex(new TextEncoder().encode(searchHeads.join('|')));
    const stopsHead = await env.BUCKET.head('pub/stops.json').catch(() => null);
    if (stopsHead?.httpMetadata?.contentEncoding === 'br' && (await env.CFG.get('stops_input_sig').catch(() => null)) === stopsInputSig) {
      console.log('publication : recherche arrêts groupée déjà installée, sources non relues');
    } else {
    const parts = new Array(srcs.length);
    await poolP(srcs.map((f, i) => [f, i]), 8, async ([f, i]) => {
      const o = await env.BUCKET.get(`idx/${f.id}/search.json`).catch(() => null);
      parts[i] = o ? await gunzipJson(o).catch(() => null) : null;
    });
    if (parts.some((x) => !x || !Array.isArray(x.s))) { stopsIncomplete = true; console.warn('publication : recherche arrêts groupée incomplète, ancien fichier gardé'); }
    else {
      /* v415 : Brotli 11. Sur 28 Mo en clair il prend ~99 s mesurées : si le
         contenu n'a pas changé et que le fichier en ligne est déjà en Brotli,
         on ne recompresse pas (empreinte gardée dans cfg/stops_hash). */
      const filesJson = JSON.stringify(parts);
      const hash = [...new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(filesJson)))].map((x) => x.toString(16).padStart(2, '0')).join('');
      const head = await env.BUCKET.head('pub/stops.json').catch(() => null);
      if (head?.httpMetadata?.contentEncoding === 'br' && (await env.CFG.get('stops_hash').catch(() => null)) === hash)
        console.log('publication : recherche arrêts groupée inchangée, déjà en Brotli 11, non recompressée');
      else {
        const body = JSON.stringify({ v: 415, at: Date.now(), files: parts });
        const p = await putJson(env, 'pub/stops.json', body);
        if (p.enc === 'br') await env.CFG.put('stops_hash', hash).catch(() => {});
        console.log(`publication : recherche arrêts groupée ${parts.length} source(s), ${parts.reduce((a, x) => a + x.s.length, 0)} arrêts, ${p.b.length} octets ${p.enc === 'br' ? 'Brotli 11' : 'gzip (repli Worker)'}`);
      }
      if (!stopsIncomplete) await env.CFG.put('stops_input_sig', stopsInputSig).catch(() => {}); /* v447 */
    }
    }
  } catch (e) { stopsIncomplete = true; console.warn('publication : recherche arrêts groupée : ' + e.message); }
  // Ancien fichier groupé : ses entrées géographiques sont reprises si leur relecture échoue
  // (décompression Brotli impossible dans certains navigateurs), pour ne jamais publier un groupé incomplet.
  let prevFiles = {};
  try { const po = await env.BUCKET.get('pub/start.json'); if (po) prevFiles = (await gunzipJson(po)).files || {}; } catch {}
  const gset = JSON.parse((await env.CFG.get('settings').catch(() => null)) || '{}');
  const prevSet = prevFiles['pub/settings.json']; const files = { 'pub/feeds.json': feedsArr, 'pub/search.json': searchArr, 'pub/settings.json': { showMapBtn: gset.showMapBtn !== false, at: prevSet && (prevSet.showMapBtn !== false) === (gset.showMapBtn !== false) && prevSet.at ? prevSet.at : Date.now() } }; /* v447 : date stable si réglage inchangé, contenu identique sautable */ /* v336 : réglage global bouton Carte, lu par chaque utilisateur dans le groupé */
  const readJson = async (k) => { const o = await env.BUCKET.get(k).catch(() => null); return o ? gunzipJson(o).catch(() => null) : null; };
  for (const f of statics) { /* v381 : meta déjà lus, aucune relecture */
    const meta = metaById.get(f.id);
    if (meta) { const { tiles, rtHist, months, ...slim } = meta; /* v371 : agencies gardées, nécessaires aux couleurs */
      /* v379 : garde-fou, un meta sans agencies ne doit jamais écraser les couleurs :
         reprendre les exploitants du groupé précédent s'ils existent. */
      if (!slim.agencies || !Object.keys(slim.agencies).length) { const prevAg = prevFiles[`idx/${f.id}/meta.json`]?.agencies; if (prevAg && Object.keys(prevAg).length) slim.agencies = prevAg; else console.warn(`publication : meta ${f.id} sans agencies, couleurs des lignes en danger`); }
      files[`idx/${f.id}/meta.json`] = { ...slim, showMapBtn: files['pub/settings.json'].showMapBtn }; } /* v355 : meta allégé dans le groupé (Chris) */ /* v342 : état du bouton Carte lu avec le flux GTFS, une seule demande (Chris) */ else if (prevFiles[`idx/${f.id}/meta.json`]) files[`idx/${f.id}/meta.json`] = prevFiles[`idx/${f.id}/meta.json`];
  }
  let incomplete = false; /* v320 : manifeste relu en repli ou région non écrite = signature NON enregistrée, la prochaine publication réessaie au lieu de rester bloquée */
  const geoIndex = await readJson('geo/index.json') || prevFiles['geo/index.json'] || null;
  if (geoIndex) {
    files['geo/index.json'] = geoIndex;
    await Promise.all(Object.keys(geoIndex.countries || {}).filter((cc) => cc !== 'EU').map(async (cc) => {
      const k = `geo/${cc}/manifest.json`;
      const fresh = await readJson(k);
      if (!fresh) { incomplete = true; console.warn(`publication : manifeste ${k} illisible, ancien exemplaire repris, signature non enregistrée`); }
      const v = fresh || prevFiles[k];
      if (v) files[k] = v;
    })); // v411 : geo/EU/colors.json n'est plus lu séparément par le téléphone, il est filtré par pays dans chaque groupé ci-dessous
  }
  /* v501 : pub/region supprimé, la liste des régions vient du manifeste /
     de l'index geo, et les positions/tailles du bundle de la recherche
     publiée précédente (réécrites à la fin si un pays est republié). */
  try { const prevSearch = await readJson('pub/search.json');
    for (const x of prevSearch || []) { const cc = String(x.c || '').toUpperCase();
      if (cc && x.bin && !binSizes[cc]?.o) binSizes[cc] = { ...(binSizes[cc] || { r: {} }), ...x.bin, r: { ...(x.bin.r || {}), ...(binSizes[cc]?.r || {}) } }; } } catch {}
  for (const [cc, v] of Object.entries(geoIndex?.countries || {})) if (cc !== 'EU' && Array.isArray(v?.regs) && v.regs.length) regsByCc[cc] = [...v.regs];
  lap('groupé préparé'); const bundle = JSON.stringify({ v: 1, at: files['pub/settings.json'].at, files }); /* v447 */
  await Promise.all([ /* v447 : déjà installé à l'identique = sauté */
    putJsonIfChanged(env, 'pub/feeds.json', feeds),
    putJsonIfChanged(env, 'pub/search.json', search),
    putJsonIfChanged(env, 'pub/start.json', bundle),
  ]);
  /* v314 : un fichier groupé par pays, lu en une demande par le téléphone pour les seuls pays
     de ses parcours enregistrés (meta des sources du pays, manifeste, listes filtrées).
     Pas de fichier de recherche d'arrêts dedans. */
  const ccs = [...new Set([...cfg.map((f) => String(f.country || '').toUpperCase()), ...Object.keys(geoIndex?.countries || {})].filter((c) => /^[A-Z]{2}$/.test(c) && c !== 'EU'))]; /* v411 : pays préparés via Europe même sans horaire GTFS installé : leur groupé région/pays est aussi publié */
  /* v384 : octets pays gardés en mémoire (forme en clair, celle que le re-GET
     décompressé rendait) : la section du fichier .bin les réutilise sans relire
     R2. Envois des pays en parallèle (4). */
  const countryPlain = new Map();
  await poolP(ccs, 4, async (cc) => {
    const ids = new Set(cfg.filter((f) => String(f.country || '').toUpperCase() === cc).map((f) => f.id));
    const cf = { 'pub/feeds.json': feedsArr.filter((f) => ids.has(f.id)), 'pub/search.json': searchArr.filter((x) => ids.has(x.id)) };
    for (const id of ids) if (files[`idx/${id}/meta.json`]) cf[`idx/${id}/meta.json`] = files[`idx/${id}/meta.json`];
    if (files['geo/index.json']) { const gc = files['geo/index.json'].countries || {}; cf['geo/index.json'] = { countries: { [cc]: gc[cc], ...(gc.EU ? { EU: gc.EU } : {}) } }; } /* v411 : entrée Europe (types préparés) dans le groupé, aucun appel en plus */
    if (files[`geo/${cc}/manifest.json`]) cf[`geo/${cc}/manifest.json`] = files[`geo/${cc}/manifest.json`];
    cf['pub/settings.json'] = files['pub/settings.json'];
    const plain = JSON.stringify({ v: 1, cc, at: files['pub/settings.json'].at, files: cf }); /* v447 */
    countryPlain.set(cc, new TextEncoder().encode(plain));
    await putJsonIfChanged(env, `pub/country/${cc}.json`, plain); /* v447 */
  });
  /* v315 : un seul fichier régional par région, sections avec index d'offsets en tête.
     Contient le groupé pays, le moteur adresses régional (adresses, tracés OSM, marche),
     l'index pfaedle et le pack pfaedle de la région. Le téléphone le lit en une demande.
     v321 : le fichier contient aussi les packs pfaedle des régions voisines/traversées
     (grille de 0,5° : latitude ±1 cellule, longitude ±3 cellules, soit 21 cellules).
     Un parcours enregistré traverse ces cellules (Genève 92_12 → 92_13, 92_14, 92_15
     mesurés dans le journal du 2026-12-20, et 93_13/93_14/93_15 vers Lausanne) : sans
     eux, chaque pack traversé était retéléchargé séparément après le fichier régional.
     Le moteur marche/adresses des voisines n'est PAS embarqué : la marche ne sert
     qu'autour des extrémités et correspondances (régions de la dalle et de la
     destination, déjà chargées), et elle pèse lourd (92_13+92_14+92_15 = 1,25 Mo
     mesurés le 2026-12-20, contre 277 Ko pour leurs trois packs pfaedle). */
  lap('listes et pays JSON écrits'); const secCache = new Map(); /* v321 : chaque section lue une seule fois par publication, même si elle sert dans plusieurs fichiers régionaux (index pfaedle, packs voisins) */
  const readSection = (key) => {
    if (!secCache.has(key)) secCache.set(key, (async () => {
      const o = await env.BUCKET.get(key).catch(() => null);
      if (!o) return null;
      const b = new Uint8Array(await o.arrayBuffer());
      return b.length ? b : null;
    })());
    return secCache.get(key);
  };
  /* v411 : couleurs Europe DANS le fichier (Chris, remplace v330/v332 séparées), filtrées au pays du groupé (+ pays voisins de la région) : jamais les 27 945 lignes entières dans chaque région. v331 : tous les téléchargements d'un pays réunis en un fichier, selon les parcours
     enregistrés. La publication ne connaît pas les extrémités (elles sont dans le téléphone),
     donc deux formes du même contenu, sections identiques :
     - pub/region/<pays>_<région>.bin : groupé pays (meta, manifeste, listes), moteur adresses de la région (tracés OSM et
       marche dedans), index et pack pfaedle de la région. Une demande si les extrémités
       des parcours sauvegardés sont dans une seule région du pays (cas de Chris, Genève).
     - pub/country/<pays>.bin : mêmes sections communes une seule fois + toutes les
       régions du pays. Une seule demande par pays si les extrémités sont dans plusieurs
       régions, au prix de la taille du pays entier (Suisse : moteurs régionaux
       17 275 489 octets mesurés le 2026-12-21), gardé ensuite selon la durée Sources.
     v414 (Chris : « grouper calendrier aussi ») : sections horaires de la
     semaine courante (part w) ET calendrier (part c) de chaque source du pays
     embarqués. Le moteur (base b, courses communes g) reste séparé, lu en
     Range contigu comme avant v412 et gardé en cache téléphone : aucune
     duplication du moteur dans les 38 régions suisses (~333 Mo évités).
     Appels froid parcours local : 2 (groupé + 1 Range base/commun).
     Duplication restante = horaires semaine + calendrier : Suisse mesurée le
     2026-12-23 (1 957 767 + 173 610) x 38 régions = ~81 Mo. Fraîcheur :
     signature contient pack@semaine, première publication de la semaine
     suivante réécrit le groupé. Semaine non embarquée : repli Range séparé.
     Temps réel Worker inchangé. */
  const binBytes = (cc, rk, sections) => { /* v455 : mêmes octets, réutilisés pour le bundle régions */
    const head0 = { v: 2, cc, rk: rk || null, at: Date.now(), sections: {} };
    let off = 0; const parts = [];
    for (const [k, b] of Object.entries(sections)) { head0.sections[k] = [off, b.length]; parts.push(b); off += b.length; }
    const head = new TextEncoder().encode(JSON.stringify(head0));
    const out = new Uint8Array(4 + head.length + off);
    new DataView(out.buffer).setUint32(0, head.length); out.set(head, 4);
    let pos = 4 + head.length; for (const b of parts) { out.set(b, pos); pos += b.length; }
    return out; };
  const writeBin = async (key, cc, rk, sections) => {
    const head0 = { v: 2, cc, rk: rk || null, at: Date.now(), sections: {} };
    let off = 0; const parts = [];
    for (const [k, b] of Object.entries(sections)) { head0.sections[k] = [off, b.length]; parts.push(b); off += b.length; }
    const head = new TextEncoder().encode(JSON.stringify(head0));
    const out = new Uint8Array(4 + head.length + off);
    new DataView(out.buffer).setUint32(0, head.length);
    out.set(head, 4); let pos = 4 + head.length;
    for (const b of parts) { out.set(b, pos); pos += b.length; }
    await env.BUCKET.put(key, out, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'public, max-age=30' } });
    return out.length;
  };
  /* v381 : un pays dont les entrées n'ont pas changé (meta, manifeste, index et
     packs pfaedle, réglage Carte) ne voit ni ses sections relues ni ses fichiers
     région/pays réécrits. Signature par pays gardée dans cfg/pub_bin_sigs. */
  const binSigs = JSON.parse((await env.CFG.get('pub_bin_sigs').catch(() => null)) || '{}');
  let binSigsDirty = false;
  const headOf = new Map(heads.map((h) => { const i = h.lastIndexOf('='); return [h.slice(0, i), h.slice(i + 1)]; }));
  /* v411 : couleurs Europe lues une seule fois par publication, filtrées par pays.
     Mesuré le 2026-12-23 : 27 945 lignes, 178 337 octets Brotli 11 au total ;
     part suisse 1 860 lignes = 11 439 octets Brotli 11, part française 9 501
     lignes = 71 544 octets. Embarquer le fichier entier dans chaque région
     multiplierait le stockage R2 et le téléchargement pour rien. Section
     présente même vide (marqueur v411 : le téléphone ne retombe alors jamais
     sur l'ancien appel séparé) ; fichier EU illisible alors que l'index
     annonce des couleurs = publication incomplète, ancien groupé gardé par
     la signature non enregistrée, jamais de couleurs écrasées par du vide. */
  let euColorRows = null;
  const euColorsOn = (geoIndex?.countries?.EU?.types || []).includes('colors'); /* v437 : décochées = ni embarquées ni gardées, même si le fichier traîne encore */
  if (euColorsOn) { try { const o = await env.BUCKET.get('geo/EU/colors.json').catch(() => null); const j = o ? await gunzipJson(o).catch(() => null) : null; if (Array.isArray(j)) euColorRows = j; } catch {}
    if (!euColorRows && +(geoIndex?.countries?.EU?.colors || 0) > 0) { incomplete = true; console.warn('publication : couleurs Europe illisibles, sections couleurs non embarquées, signature non enregistrée'); } }
  else await env.BUCKET.delete('geo/EU/colors.json').catch(() => {}); /* v437 */
  const euSecCache = new Map();
  const euColorsSection = (cc) => {
    if (!euSecCache.has(cc)) euSecCache.set(cc, (async () => {
      if (!euColorRows) return null;
      const rows = euColorRows.filter((r) => Array.isArray(r) && r[6] === cc);
      const plain = new TextEncoder().encode(JSON.stringify(rows));
      try { const zlib = await import('node:zlib'); const b = await new Promise((res, rej) => zlib.brotliCompress(plain, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 11 } }, (e, x) => e ? rej(e) : res(x))); return [`geo/EU/colors-${cc}.json.br`, new Uint8Array(b)]; }
      catch { const gz = await new Response(new Blob([plain]).stream().pipeThrough(new CompressionStream('gzip'))).arrayBuffer(); return [`geo/EU/colors-${cc}.json.gz`, new Uint8Array(gz)]; } /* Worker sans node:zlib : gzip, le téléphone décode les deux */
    })());
    return euSecCache.get(cc);
  };
  const euNeighborCcs = (rk) => { const [la, lo] = rk.split('_').map(Number), out = [];
    for (const [cc2, v] of Object.entries(geoIndex?.countries || {})) { if (cc2 === 'EU' || !Array.isArray(v?.regs)) continue;
      if (v.regs.some((k) => { const [a, b] = k.split('_').map(Number); return Math.abs(a - la) <= 1 && Math.abs(b - lo) <= 1; })) out.push(cc2); }
    return out; }; /* pays dont une région publiée touche la région du groupé : lignes transfrontalières couvertes sans embarquer toute l'Europe */
  /* v414 : sections horaires semaine courante (part w) + calendrier (part c). */
  const engWeekOf = (id) => { const meta = metaById.get(id); if (!meta?.rtPacks || !meta.rt) return null;
    let ymd; try { ymd = new Intl.DateTimeFormat('en-CA', { timeZone: meta.tz || 'Europe/Zurich', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date()).replace(/-/g, ''); }
    catch { const d = new Date(); ymd = '' + d.getUTCFullYear() + String(d.getUTCMonth() + 1).padStart(2, '0') + String(d.getUTCDate()).padStart(2, '0'); }
    const v = meta.rt[ymd] || meta.rt[Object.keys(meta.rt).sort().filter((d) => d <= ymd).pop()];
    if (typeof v !== 'string' || !v.includes('@')) return null; /* pack régional ancien format : repli Range séparé */
    const [HF, ks] = v.split('@'), P = meta.rtPacks[HF], k = +ks;
    if (!P || !P.w?.[k] || !P.b || !P.g) return null;
    return { id, HF, k, P, parts: [['b', P.b], ['g', P.g], ...(P.c ? [['c', P.c]] : []), ['w' + k, P.w[k]]] }; };
  const engSections = async (cc) => { const out = {}; let bytes = 0, ok = true;
    for (const id of cfg.filter((f) => String(f.country || '').toUpperCase() === cc && f.kind === 'static').map((f) => f.id)) {
      const ew = engWeekOf(id); if (!ew) continue;
      for (const [name, ol] of ew.parts) { if (!name.startsWith('w') && name !== 'c') continue; /* v414 : horaires + calendrier, moteur base/commun séparé */
        try { const b = await sliceOf(env, `idx/${id}/o/${ew.HF}.json`, ol); out[`idx/${id}/o/${ew.HF}.json#${ol[0]}-${ol[1]}`] = b; bytes += b.length; }
        catch (e) { ok = false; console.warn(`publication : section horaires ${id} ${name} illisible : ${e.message}`); } } }
    return { sections: out, bytes, ok }; };
  /* v501 (Chris : « Supprimer les copies R2 », suppression automatique à la
     publication, aucun bouton manuel) : le bundle régions + le commun sont
     la copie canonique Adresses & lieux. Les fichiers d'origine geo/<cc>/o/
     et les groupés régions individuels pub/region/ sont supprimés par la
     publication après écriture vérifiée du bundle. Une republication sans
     réindexation geo (nouvelle semaine, réglage Carte, couleurs Europe)
     relit donc les sections geo dans le bundle/commun existants, au lieu
     des fichiers d'origine disparus. Origine encore présente (juste après
     une indexation geo, avant la publication qui suit) = lue en premier. */
  const parseBin = (buf) => { if (!buf || buf.length < 4) return null;
    const hl = new DataView(buf.buffer, buf.byteOffset).getUint32(0);
    if (hl > buf.length - 4) return null;
    const head = JSON.parse(new TextDecoder().decode(buf.subarray(4, 4 + hl))), out = new Map();
    for (const [k, [o, l]] of Object.entries(head.sections || {})) out.set(k, buf.subarray(4 + hl + o, 4 + hl + o + l));
    return out; };
  const canonCache = new Map();
  const canonSections = (cc) => { if (!canonCache.has(cc)) canonCache.set(cc, (async () => {
      const out = new Map();
      const common = parseBin(await readSection(`pub/country/${cc}-common.bin`));
      if (common) for (const [k, b] of common) out.set(k, b);
      const bundle = parseBin(await readSection(`pub/country/${cc}-regions.bin`));
      if (bundle) for (const rb of bundle.values()) { const secs = parseBin(rb); if (secs) for (const [k, b] of secs) if (!out.has(k)) out.set(k, b); }
      return out; })().catch(() => new Map()));
    return canonCache.get(cc); };
  /* Section geo à embarquer pour un moteur (base ou région) : [clé, octets].
     Carte ouverte = fichier entier ; carte fermée = tranche main seule.
     Depuis le bundle, une section déjà réduite à main (#début-longueur)
     ne peut pas redevenir entière : retour null, publication incomplète
     nommée par l'appelant, jamais un tracé/marche inventé. */
  const geoEmbed = async (cc, ent, mapOn) => { if (!ent?.h) return null;
    const key = `geo/${cc}/o/${ent.h}.bin`, mo = ent.off?.main;
    const origin = await readSection(key);
    if (origin) { if (mapOn) return [key, origin];
      if (mo) return [`${key}#${mo[0]}-${mo[1]}`, origin.subarray(mo[0], mo[0] + mo[1])];
      return null; }
    const secs = await canonSections(cc);
    const full = secs.get(key);
    if (full) { if (mapOn) return [key, full];
      if (mo) return [`${key}#${mo[0]}-${mo[1]}`, full.subarray(mo[0], mo[0] + mo[1])];
      return null; }
    if (!mapOn && mo) { const sliced = secs.get(`${key}#${mo[0]}-${mo[1]}`);
      if (sliced) return [`${key}#${mo[0]}-${mo[1]}`, sliced]; }
    return null; };
  /* v501 : suppression automatique des copies (voir plus bas), aussi sur
     le chemin « déjà installé » : une publication interrompue après
     l'écriture du bundle ne doit pas laisser les copies pour toujours. */
  const deleteCopies = async (cc, man, regs, mapOn) => {
    if (!mapOn || !(man?.engine?.h || Object.keys(regs).length)) return;
    const doomed = new Set();
    if (man?.engine?.h) doomed.add(`geo/${cc}/o/${man.engine.h}.bin`);
    for (const r of Object.values(regs)) if (r.h) doomed.add(`geo/${cc}/o/${r.h}.bin`);
    try { let cur; do { const l = await env.BUCKET.list({ prefix: `pub/region/${cc}_`, cursor: cur, limit: 1000 });
      for (const o of l.objects || []) doomed.add(o.key); cur = l.truncated ? l.cursor : null; } while (cur); } catch {}
    const keys = [...doomed]; let bytes = 0, present = 0;
    await poolP(keys, 16, async (k) => { const h = await env.BUCKET.head(k).catch(() => null); if (h) { present++; bytes += h.size || 0; } });
    if (!present) return;
    for (let i = 0; i < keys.length; i += 1000) await env.BUCKET.delete(keys.slice(i, i + 1000)).catch((e) => { incomplete = true; console.warn(`publication : suppression copies ${cc} : ${e.message}`); });
    let left = 0; await poolP(keys, 16, async (k) => { if (await env.BUCKET.head(k).catch(() => null)) left++; });
    if (left) { incomplete = true; console.warn(`publication : ${left} copie(s) ${cc} encore sur R2 après suppression`); }
    else console.log(`publication : copies ${cc} supprimées automatiquement, ${present} fichier(s), ${(bytes / 1e6).toFixed(1)} Mo libérés, vérifiés absents (bundle canonique)`);
  };
  for (const cc of ccs) {
    const man = files[`geo/${cc}/manifest.json`]; const regs = man?.engine?.reg || {}; /* v439 : commun écrit même sans régions geo (pays GTFS, Adresses décochées) */
    const idsCc = cfg.filter((f) => String(f.country || '').toUpperCase() === cc).map((f) => f.id);
    const mapOnCc = files['pub/settings.json']?.showMapBtn !== false;
    const pfOnCc = mapOnCc && (geoIndex?.countries?.[cc]?.types || []).includes('pfaedle'); /* v439 : pfaedle décoché = ni index ni packs embarqués */
    const packKeys = pfOnCc ? Object.keys(regs).flatMap((rk) => idsCc.map((id) => `geo/${cc}/pfaedle/${id}/reg/${rk}.br`)) : [];
    const binEntry0 = binSigs[cc];
    const binSigParts = ['v501' /* v501 : réécriture une fois, bundle canonique, copies supprimées */ , 'v455' /* v455 : bundle régions */ , 'v444' /* v444 : réécriture forcée, garde base couleurs */ , 'v441' /* v441 : réécriture forcée */ , 'v440' /* v440 : réécriture forcée, aucun ancien groupé région gardé par signature */ , 'v439' /* v439 : réécriture sans duplication */ , 'v437' /* v437 : réécriture des groupés sans sections retirées (couleurs Europe, types décochés) */ , 'v416' /* v416 : force réécriture des groupés région/pays — ceux en ligne dataient d'avant v409 (2 sections, sans horaires/calendrier/couleurs Europe), d'où moteur en 2 Range et régions en double sur la capture du 23.12 20 h 28 */, cc, cfg.filter((f) => String(f.country || '').toUpperCase() === cc && f.kind === 'static').map((f) => { const ew = engWeekOf(f.id); return ew ? ew.HF + '@' + ew.k : '-'; }).join(','), headOf.get('geo/EU/colors.json') || '-', 'map:' + mapOnCc, headOf.get(`geo/${cc}/manifest.json`) || '-',
      ...idsCc.map((id) => headOf.get(`idx/${id}/meta.json`) || '-'),
      ...idsCc.map((id) => headOf.get(`geo/${cc}/pfaedle/${id}/shapes-index.json.br`) || '-'),
      JSON.stringify(Object.entries(regs).map(([rk, r]) => [rk, r.h || '']))];
    const hashParts = (a) => a.join('|').split('').reduce((h, c) => (Math.imul(h, 31) + c.charCodeAt(0)) | 0, 0) + '';
    const binSigBase = hashParts(binSigParts); /* v447 : sans les head de chaque pack pfaedle */
    const regsOk = !Object.keys(regs).length || !!(await env.BUCKET.head(`pub/country/${cc}-regions.bin`).catch(() => null)); /* v501 : bundle présent = régions publiées, pub/region supprimé */
    /* v447 : base identique (meta, manifeste, index pfaedle, régions, semaine,
       couleurs, Carte) + commun et régions présents = saut immédiat, sans
       head sur chaque pack ni relecture de section. */
    if (binEntry0 && typeof binEntry0 === 'object' && binEntry0.base === binSigBase && regsOk
        && await env.BUCKET.head(`pub/country/${cc}-common.bin`).catch(() => null)
        && (!Object.keys(regs).length || await env.BUCKET.head(`pub/country/${cc}-regions.bin`).catch(() => null))) { /* v455 */
      console.log(`publication : ${cc} déjà installé, groupés sautés immédiatement`);
      await deleteCopies(cc, man, regs, mapOnCc); /* v501 */
      continue;
    }
    const packHeads = await poolP(packKeys, 16, async (k) => k + '=' + (await headTag(env, k))); /* v384 */
    const binSig = hashParts([...binSigParts, ...packHeads]);
    const binEntry = binSigs[cc], binEntrySig = typeof binEntry === 'string' ? binEntry : binEntry?.s;
    if (binEntrySig === binSig && regsOk
        && await env.BUCKET.head(`pub/country/${cc}-common.bin`).catch(() => null)) {
      binSigs[cc] = { s: binSig, base: binSigBase, regs: Object.keys(regs) }; binSigsDirty = true; /* v447 : prochain passage sans head packs */
      console.log(`publication : ${cc} inchangé, fichiers région/pays non réécrits`);
      await deleteCopies(cc, man, regs, mapOnCc); /* v501 */
      continue;
    }
    const countryBytes = countryPlain.get(cc) || null; /* v384 : gardés en mémoire, aucun re-GET */
    const ids = cfg.filter((f) => String(f.country || '').toUpperCase() === cc).map((f) => f.id);
    const common = {};
    /* v414 : horaires semaine + calendrier dans le groupé, moteur base/commun séparé Range */
    const engFull = await engSections(cc);
    const engRegional = engFull;
    if (!engFull.ok) incomplete = true;
    console.log(`publication : ${cc} horaires semaine + calendrier ${engFull.bytes} octets dans le commun pays seul (v439, aucune duplication régionale), moteur base/commun séparé Range`);
    if (countryBytes) common[`pub/country/${cc}.json`] = countryBytes;
    { const es = await euColorsSection(cc); if (es) common[es[0]] = es[1]; } /* v411 : couleurs Europe du pays dans le même appel groupé */
    const mapOn = files['pub/settings.json']?.showMapBtn !== false; /* v347 : carte désactivée = ni chemins à pied ni tracés dans le fichier téléchargé */
    if (pfOnCc) for (const id of ids) { const b = await readSection(`geo/${cc}/pfaedle/${id}/shapes-index.json.br`); if (b) common[`geo/${cc}/pfaedle/${id}/shapes-index.json.br`] = b; }
    /* v409 : moteur de base du pays dans le groupé (avant : relu séparément à chaque
       ouverture de carte/recherche, un des 22 appels adresses de la capture du 23.12) */
    /* v410 : base du pays toujours dans le groupé (lieux, adresses, POI, couleurs
       du pays, near) même carte désactivée ; carte désactivée = seule la section
       principale, ni tracés ni marche téléchargés (règle v347 conservée). */
    if (man?.engine?.h) { const emb = await geoEmbed(cc, man.engine, mapOn); /* v501 : origine ou bundle canonique */
      if (emb) common[emb[0]] = emb[1];
      /* v444 : un pays qui annonce des couleurs doit avoir sa base (couleurs
         dedans) dans le commun, sinon publication incomplète nommée et
         signature non enregistrée, jamais un commun sans couleurs en silence. */
      if (+(geoIndex?.countries?.[cc]?.colors || 0) > 0 && !Object.keys(common).some((k) => k.startsWith(`geo/${cc}/o/${man.engine.h}.bin`))) { incomplete = true; console.warn(`publication : base couleurs ${cc} absente du commun alors que l'index annonce ${geoIndex.countries[cc].colors} couleurs, signature non enregistrée`); } }
    else if (+(geoIndex?.countries?.[cc]?.colors || 0) > 0) { incomplete = true; console.warn(`publication : ${cc} annonce des couleurs sans moteur geo publié, signature non enregistrée`); }
    Object.assign(common, engFull.sections); /* v439 : semaine + calendrier dans le commun pays, une seule fois */
    let ccIncomplete = false;
    /* v439 (Chris 24.12 13 h 14 : « Nettoie Groupés région/pays (pub/) 948 Mo ») :
       mesuré sur R2, les groupés attendus CH/CZ faisaient 549 + 340 Mo de régions
       + 55 Mo de pays, parce que chaque région dupliquait le commun (semaine,
       calendrier, listes) et ses 8 voisines geo. Nouveau format : commun pays
       une fois (pub/country/<cc>-common.bin), chaque région ne contient que son
       moteur geo et son pack pfaedle. Le téléphone lit commun + régions des
       parcours sauvegardés, puis une région geo seule par région traversée hors
       parcours. Stockage pub/ attendu : commun CH/CZ + geo CH ~17 Mo + CZ ~35 Mo
       + listes/recherche, soit de l'ordre de 65 Mo au lieu de 948. */
    const regionBins = {}; /* v455 : octets régions pour le bundle */
    await poolP(Object.entries(regs), 8, async ([rk, r]) => {
      const sections = {};
      const add = async (key, into) => { const b = await readSection(key); if (b) into[key] = b; };
      const addEng = async (ent, into) => { const emb = await geoEmbed(cc, ent, mapOn); if (emb) into[emb[0]] = emb[1]; }; /* v501 */
      await addEng(r, sections);
      if (pfOnCc) for (const id of ids) await add(`geo/${cc}/pfaedle/${id}/reg/${rk}.br`, sections);
      for (const cc2 of euNeighborCcs(rk)) { if (cc2 === cc) continue; const es = await euColorsSection(cc2); if (es) sections[es[0]] = es[1]; } /* couleurs voisines, quelques Ko */
      if (!Object.keys(sections).length) { ccIncomplete = true; console.warn(`publication : région ${cc}_${rk} non écrite (aucune section geo)`); return; }
      const rb = binBytes(cc, rk, sections); regionBins[rk] = rb; /* v501 : bundle seul, aucun fichier pub/region individuel écrit */
      (binSizes[cc] = binSizes[cc] || { r: {} }).r[rk] = rb.length; /* v440 : taille réelle pour pub/search.json */
    });
    if (ccIncomplete) incomplete = true;
    if (!Object.keys(common).length) { incomplete = true; console.warn(`publication : commun pays ${cc} non écrit (aucune section)`); continue; }
    const n = await writeBin(`pub/country/${cc}-common.bin`, cc, null, common); (binSizes[cc] = binSizes[cc] || { r: {} }).c = n; /* v440 */
    /* v455 (capture 24.12 20 h 26 : commun + 7 régions = 8 appels) : bundle
       pub/country/<cc>-regions.bin, sections = fichiers régions tels quels,
       positions publiées dans pub/search.json (bin.o). Le téléphone lit les
       seules régions concernées en UN Range multiple, aucun voisin téléchargé.
       Prix R2 : duplication des régions geo une fois (CH de l'ordre de la
       somme des régions publiées), fichiers régions gardés pour région
       traversée seule et repli. */
    if (Object.keys(regionBins).length) { const secs = {}; for (const rk of Object.keys(regionBins).sort()) secs[`pub/region/${cc}_${rk}.bin`] = regionBins[rk];
      let bundle = binBytes(cc, 'regions', secs);
      const headLen = new DataView(bundle.buffer, bundle.byteOffset).getUint32(0);
      const head = JSON.parse(new TextDecoder().decode(bundle.subarray(4, 4 + headLen)));
      const offs = {}; for (const [k, [o, l]] of Object.entries(head.sections)) offs[k.slice(`pub/region/${cc}_`.length, -4)] = [4 + headLen + o, l];
      await env.BUCKET.put(`pub/country/${cc}-regions.bin`, bundle, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'public, max-age=30' } });
      binSizes[cc].o = offs; binSizes[cc].bnd = bundle.length;
      console.log(`publication : pub/country/${cc}-regions.bin ${bundle.length} octets, ${Object.keys(offs).length} régions, positions dans search`); }
    console.log(`publication : pub/country/${cc}-common.bin ${n} octets, ${Object.keys(regs).length} régions geo seules`);
    /* v501 : suppression automatique des copies, aucun bouton manuel,
       seulement après commun + bundle écrits sans région manquante et
       carte ouverte (sections entières dans le bundle ; carte fermée,
       tranche main seule, origine gardée pour rouvrir la carte). */
    if (!ccIncomplete) await deleteCopies(cc, man, regs, mapOn);
    else if (!mapOn && Object.keys(regs).length)
      console.log(`publication : copies ${cc} gardées (carte fermée : bundle en tranche main seule)`);
    if (!ccIncomplete) { binSigs[cc] = { s: binSig, base: binSigBase, regs: Object.keys(regs) }; /* v447 */ binSigsDirty = true;
      regsByCc[cc] = [...new Set([...(regsByCc[cc] || []), ...Object.keys(regs)])].sort();
    }
  }
  /* v437 (Chris, capture 24.12 11 h 59 : « Autre 777 Mo ») : les groupés pub/region et
     pub/country des pays retirés d'Adresses & lieux (ou régions disparues) n'étaient jamais
     supprimés — cleanOrphans gardait tout pub/region/ et pub/country/. Ici, après écriture des
     groupés attendus, tout groupé hors de l'ensemble attendu est supprimé. Attendu : .json pour
     chaque pays de ccs, .bin pays + régions du manifeste pour les pays avec régions publiées.
     Index geo illisible = aucune suppression (protection). */
  if (geoIndex?.countries) {
    const expected = new Set();
    for (const cc of ccs) { expected.add(`pub/country/${cc}.json`); expected.add(`pub/country/${cc}-common.bin`); expected.add(`pub/country/${cc}-regions.bin`); /* v455 */ /* v439 : ancien pub/country/<cc>.bin jamais attendu, supprimé */
      const regs = files[`geo/${cc}/manifest.json`]?.engine?.reg || {};
      const manKnown = !!files[`geo/${cc}/manifest.json`] || !geoIndex.countries[cc];
      /* v501 : pub/region n'est plus attendu (bundle canonique) ; gardé
         seulement si le manifeste est illisible ou le bundle absent, pour
         ne jamais supprimer la dernière copie des régions. */
      if (!manKnown || (Object.keys(regs).length && !(await env.BUCKET.head(`pub/country/${cc}-regions.bin`).catch(() => null))))
        for (const k of pubKeys) if (k.startsWith(`pub/region/${cc}_`)) expected.add(k); }
    const stale = pubKeys.filter((k) => !expected.has(k));
    if (stale.length) { for (let i = 0; i < stale.length; i += 1000) await env.BUCKET.delete(stale.slice(i, i + 1000)).catch((e) => { incomplete = true; console.warn('publication : suppression groupés retirés : ' + e.message); });
      /* v441 : relecture, un groupé encore présent = publication incomplète nommée, pas un succès silencieux */
      { const want = new Set(stale); let cur3, left = 0;
        do { const l = await env.BUCKET.list({ prefix: 'pub/', cursor: cur3, limit: 1000 }); cur3 = l.truncated ? l.cursor : null;
          for (const o of l.objects) if (want.has(o.key)) left++; } while (cur3);
        if (left) { incomplete = true; console.warn(`publication : ${left} groupé(s) retiré(s) encore sur R2 après suppression`); }
        else console.log(`publication : ${stale.length} groupé(s) de pays/régions retirés supprimés de R2, vérifiés absents`); }
      for (const cc of Object.keys(regsByCc)) { const manRegs = files[`geo/${cc}/manifest.json`]?.engine?.reg; if (manRegs) regsByCc[cc] = Object.keys(manRegs); } } /* v501 : régions = manifeste, bundle canonique */
  }
  /* v440 : pub/search.json était écrit AVANT la réécriture des groupés, ses tailles
     bin restaient celles de l'ancien format (régions CH ~1,9 Mo annoncées alors que
     le fichier geo seul en fait ~0,6). Réécrit ici avec les tailles réelles, et le
     cache d'affichage du stockage invalidé : la capture du 24.12 13 h 22 montrait
     encore 887 Mo de régions alors que le run #578 venait de les réécrire. */
  try { for (const x of searchArr) { const cc = String(x.c || '').toUpperCase(); if (binSizes[cc]) x.bin = binSizes[cc]; if (regsByCc[cc]) x.regs = regsByCc[cc]; }
    await putJsonIfChanged(env, 'pub/search.json', JSON.stringify(searchArr)); /* v447 */ } catch (e) { incomplete = true; console.warn('publication : tailles search non réécrites : ' + e.message); }
  await env.BUCKET.delete('cfg/storage_cache').catch(() => {}); /* v440 */
  lap('fichiers région/pays terminés'); if (binSigsDirty) { sig = sigOf(heads); await env.CFG.put('pub_bin_sigs', JSON.stringify(binSigs)).catch(() => {}); } /* v384 : signature recalculée une fois, après tous les pays */
  if (incomplete || stopsIncomplete || !combineOk) console.warn('publication incomplète : signature non enregistrée, réessai à la prochaine publication');
  else await env.CFG.put('pub_sig', sig);
  await flushPubHashes(env); /* v447 */
  return true;
}

// Consommation Cloudflare (taille R2, opérations classe A / B du mois) publiée dans pub/usage.json
// pour l'onglet Consommation de la page Sources. Identifiants : cfg/cf_usage (enregistrés depuis
// la page Sources) ou variables d'environnement CF_ACCOUNT_ID + CF_ANALYTICS_TOKEN (secrets GitHub).
export async function publishUsage(env, force = false) {
  const cfg = JSON.parse((await env.CFG.get('cf_usage')) || '{}');
  const account = cfg.account || env.CF_ACCOUNT_ID || '', token = cfg.token || env.CF_ANALYTICS_TOKEN || '';
  if (!account || !token) return false;
  const cached = JSON.parse((await env.CFG.get('usage_cache')) || 'null');
  if (!force && cached && Date.now() - cached.at < 5 * 60e3) return false; // sur demande (écran Consommation), toujours republier
  const now = new Date(), d0 = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
  const m0 = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1)), st0 = new Date(now - 2 * 86400e3);
  const query = `query($a:String!,$m0:Time!,$t1:Time!,$s0:Time!){viewer{accounts(filter:{accountTag:$a}){
    ops:r2OperationsAdaptiveGroups(limit:10000,filter:{datetime_geq:$m0,datetime_leq:$t1}){sum{requests}dimensions{actionType bucketName}}
    st:r2StorageAdaptiveGroups(limit:1000,filter:{datetime_geq:$s0,datetime_leq:$t1},orderBy:[datetime_DESC]){max{payloadSize metadataSize objectCount}dimensions{bucketName datetime}}
    wk:workersInvocationsAdaptive(limit:10000,filter:{datetime_geq:$m0,datetime_leq:$t1,scriptName:"busdirectv2"}){sum{requests}dimensions{date}}}}}`;
  const r = await fetch('https://api.cloudflare.com/client/v4/graphql', { method: 'POST', signal: AbortSignal.timeout(30000), /* v384 */
    headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
    body: JSON.stringify({ query, variables: { a: account, m0: m0.toISOString(), t1: now.toISOString(), s0: st0.toISOString() } }) });
  const j = await r.json();
  if (j.errors?.length) throw new Error(j.errors.map((e) => e.message).join(' · '));
  const A = j.data?.viewer?.accounts?.[0] || {};
  const CLASS_A = new Set(['ListBuckets', 'PutBucket', 'ListObjects', 'ListObjectsV2', 'PutObject', 'CopyObject', 'CompleteMultipartUpload', 'CreateMultipartUpload', 'ListMultipartUploads', 'UploadPart', 'UploadPartCopy', 'ListParts', 'PutBucketEncryption', 'PutBucketCors', 'PutBucketLifecycleConfiguration']);
  const CLASS_B = new Set(['HeadBucket', 'HeadObject', 'GetObject', 'UsageSummary', 'GetBucketEncryption', 'GetBucketLocation', 'GetBucketCors', 'GetBucketLifecycleConfiguration']);
  const buckets = {}; let ca = 0, cb = 0;
  for (const x of A.ops || []) { const n = x.sum?.requests || 0, t = x.dimensions?.actionType, bk = x.dimensions?.bucketName || '?';
    buckets[bk] ||= { a: 0, b: 0, size: 0, objects: 0 };
    if (CLASS_A.has(t)) { ca += n; buckets[bk].a += n; } else if (CLASS_B.has(t)) { cb += n; buckets[bk].b += n; } }
  const seen = new Set(); let size = 0, objects = 0;
  for (const x of A.st || []) { const bk = x.dimensions?.bucketName; if (!bk || seen.has(bk)) continue; seen.add(bk);
    const sz = (x.max?.payloadSize || 0) + (x.max?.metadataSize || 0); size += sz; objects += x.max?.objectCount || 0;
    buckets[bk] ||= { a: 0, b: 0, size: 0, objects: 0 }; buckets[bk].size = sz; buckets[bk].objects = x.max?.objectCount || 0; }
  const wkDays = {}; let wkMonth = 0;
  for (const x of A.wk || []) { const d = x.dimensions?.date, n = x.sum?.requests || 0; if (d) { wkDays[d] = (wkDays[d] || 0) + n; wkMonth += n; } }
  const out = { at: Date.now(), worker: { days: wkDays, month: wkMonth },
    day: { from: d0.toISOString(), to: now.toISOString(), requests: 0 },
    month: { from: m0.toISOString(), to: now.toISOString(), requests: 0, classA: ca, classB: cb },
    r2: { size, objects }, buckets,
    limits: { requestsDay: 100000, classA: 1e6, classB: 1e7, size: 10e9 } };
  await env.CFG.put('usage_cache', JSON.stringify(out));
  await putJson(env, 'pub/usage.json', JSON.stringify(out), 'public, max-age=60'); /* v415 : Brotli 11 */
  return true;
}
