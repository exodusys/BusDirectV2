export const INDEX_FMT = 15; // format de l'index (changer ce nombre provoque une réindexation)
// Logique de téléchargement / indexation, exécutée par GitHub Actions.
import { buildSearch, buildIndex } from './gtfs.js';
import { withAuth } from './auth.js';

// Configuration rangée dans R2 (aucun espace KV à créer)
export const r2kv = (B) => ({
  get: async (k) => { const o = await B.get('cfg/' + k); return o ? o.text() : null; },
  put: (k, v) => B.put('cfg/' + k, v),
});
export const withCfg = (env) => (env.CFG ? env : { ...env, CFG: r2kv(env.BUCKET) });

export async function getConfig(env) {
  return JSON.parse((await env.CFG.get('feeds')) || '[]');
}

// Télécharge un GTFS statique seulement s'il a changé (ETag / Last-Modified)
// État de toutes les sources dans un seul fichier (lecture rapide de /feeds)
export async function getStatus(env) { return JSON.parse((await env.CFG.get('status')) || '{}'); }
// Verrou en mémoire : les écritures du fichier d'état ne se marchent pas dessus quand plusieurs sources tournent en parallèle
let chain = Promise.resolve();
const locked = (fn) => { const p = chain.then(fn, fn); chain = p.catch(() => {}); return p; };
export async function setStatus(env, id, val) {
  return locked(async () => {
    const st = await getStatus(env);
    if (val === null) delete st[id]; else st[id] = val;
    await env.CFG.put('status', JSON.stringify(st));
  });
}
// Suppression : la source quitte la configuration, ses fichiers R2 partent à la corbeille
export async function deleteFeeds(env, ids) {
  ids = new Set(ids); cfgCache = null; /* v381 */
  const cfg = await getConfig(env);
  await env.CFG.put('feeds', JSON.stringify(cfg.filter((f) => !ids.has(f.id))));
  await locked(async () => { const st = await getStatus(env); ids.forEach((id) => delete st[id]); await env.CFG.put('status', JSON.stringify(st)); });
  const pend = JSON.parse((await env.CFG.get('pending')) || '[]').filter((id) => !ids.has(id));
  await env.CFG.put('pending', JSON.stringify(pend));
  // Tous les fichiers de la source : GTFS, métadonnées, index (le reste du dossier idx/ est vidé par emptyTrash), recherche, copie temps réel
  const keys = [...ids].flatMap((id) => ['gtfs/' + id + '.zip', 'cfg/meta:' + id, 'idx/' + id + '/meta.json', 'idx/' + id + '/search.json', 'rt/' + id + '.pb']);
  const rts = JSON.parse((await env.CFG.get('rt_state')) || '{}'); let rtChanged = false;
  for (const id of ids) if (rts[id]) { delete rts[id]; rtChanged = true; }
  if (rtChanged) await env.CFG.put('rt_state', JSON.stringify(rts));
  for (let i = 0; i < keys.length; i += 1000) await env.BUCKET.delete(keys.slice(i, i + 1000));
  const trash = JSON.parse((await env.CFG.get('trash')) || '[]');
  await env.CFG.put('trash', JSON.stringify([...new Set([...trash, ...ids])]));
  await sweepGtfs(env).catch(() => {});
  return ids.size;
}
/* v381 : liste des sources gardée 15 s en mémoire (la progression la relisait à chaque
   signalement, en série sur R2) ; une suppression est vue au plus 15 s plus tard. */
let cfgCache = null;
const stillInstalled = async (env, id) => {
  if (!cfgCache || Date.now() - cfgCache.at > 15000) cfgCache = { at: Date.now(), ids: new Set((await getConfig(env)).map((f) => f.id)) };
  return cfgCache.ids.has(id);
};
class Cancelled extends Error {}

export async function refreshOne(env, f, force = false) {
  const t0 = Date.now();
  const st0 = (await getStatus(env))[f.id];
  const res = await refreshInner(env, f, force).catch((e) => ({ id: f.id, status: e instanceof Cancelled ? 'annulée' : 'erreur ' + e.message, cancelled: e instanceof Cancelled }));
  // Supprimée pendant le traitement : on efface tout ce qui a été écrit
  if (res.cancelled || !(await stillInstalled(env, f.id))) {
    await deleteFeeds(env, [f.id]); await emptyTrash(env, 2000);
    return { id: f.id, status: 'annulée (source supprimée)' };
  }
  // Index purgé (🗑️ .json) pendant le traitement : à refaire
  if (+((await env.CFG.get('purged_at')) || 0) > t0) { await setStatus(env, f.id, null); await queue(env, [f.id]); return { id: f.id, status: 'à refaire (index purgé pendant le traitement)' }; }
  // Fichier de recherche des arrêts (manquant sur les index faits avant cette version)
  let search = st0?.search;
  if (!/^erreur/.test(res.status || '') && (res.stops != null || !search || !(await env.BUCKET.head('idx/' + f.id + '/search.json')))) {
    try { search = await buildSearch(env.BUCKET, f); } catch (e) { console.log('Recherche ' + f.id + ' : ' + e.message); }
  }
  // Le zip n'est plus utile une fois l'index et la recherche faits (retéléchargé à la prochaine mise à jour)
  if (res.dropZip) { await env.BUCKET.delete(['gtfs/' + f.id + '.zip']).catch(() => {}); delete res.dropZip; }
  const m = JSON.parse((await env.CFG.get('meta:' + f.id)) || '{}');
  await setStatus(env, f.id, { ...res, search, at: new Date().toISOString(), updated: m.updated || null, running: false, pct: 100, fmt: res.stops != null ? INDEX_FMT : st0?.fmt });
  return res;
}
/* v382 : progression détaillée, écrite par l'indexeur dans UN fichier cfg/progress.
   Écritures regroupées : au plus une toutes les 2,5 s (1 écriture R2 classe A),
   immédiate au démarrage/fin/erreur de chaque source. Pourcentages mesurés
   (octets téléchargés, fichiers écrits, régions terminées), jamais extrapolés. */
export function progHub(env) {
  if (env._prog) return env._prog;
  const P = env._prog = { runId: Date.now().toString(36), startedAt: Date.now(), updatedAt: Date.now(), phase: 'indexation', items: {}, _last: 0, _timer: null, _dirty: false };
  P.flush = async (force) => {
    if (!P._dirty && !force) return;
    const wait = 2500 - (Date.now() - P._last);
    if (!force && wait > 0) { if (!P._timer) P._timer = setTimeout(() => { P._timer = null; P.flush(true).catch(() => {}); }, wait); return; }
    P._dirty = false; P._last = Date.now(); P.updatedAt = Date.now();
    const { _last, _timer, _dirty, flush, set, ...pub } = P;
    await env.CFG.put('progress', JSON.stringify(pub)).catch(() => {});
  };
  P.set = (id, patch, force) => { P.items[id] = { ...(P.items[id] || {}), ...patch, updatedAt: Date.now() }; P._dirty = true; return P.flush(force); };
  return P;
}
// Progression visible dans « Installées » pendant le traitement
const progressOf = (env, f) => async (pct, step, w, detail) => {
  if (!(await stillInstalled(env, f.id))) throw new Cancelled('source supprimée'); // arrêt immédiat
  const P = progHub(env), cur = P.items[f.id] || {};
  await P.set(f.id, { name: f.name || f.id, state: 'running', pct: Math.max(cur.pct || 0, Math.min(99, Math.round(pct))), step, ...(detail || {}), startedAt: cur.startedAt || Date.now() });
  // statut historique : écrit seulement si l'étape change ou toutes les 10 s (moins d'écritures R2)
  const now = Date.now();
  if (cur._stStep !== step || now - (cur._stAt || 0) > 10000) {
    P.items[f.id]._stStep = step; P.items[f.id]._stAt = now;
    await locked(async () => {
      const st = await getStatus(env), c = st[f.id] || {};
      st[f.id] = { ...c, running: true, pct: Math.round(pct), step, at: c.at || new Date().toISOString(), startedAt: pct <= 5 || !c.running ? new Date().toISOString() : c.startedAt, beat: new Date().toISOString(), by: env.INDEXER_RUN || 'github', w: w || (pct < 60 ? undefined : c.w) };
      await env.CFG.put('status', JSON.stringify(st));
    });
  }
};
// Horaires du moteur rapide bientôt épuisés (préparés jusqu'à J+7) : on refait l'index quand il reste moins de 2 jours
// J+X choisi dans Réglages : marge de 1 jour (X ≤ 3) ou 2 jours → index refait environ tous les X − 1 (ou X − 2) jours
async function rtStale(env, id) {
  const cm = await env.BUCKET.get(`idx/${id}/meta.json`); if (!cm) return true;
  const m = await cm.json().catch(() => ({})); if (m.fmt !== INDEX_FMT) return true;
  const S = await getSettings(env), X = S.rtDays ?? 7; if ((m.rtd ?? 7) !== X || (m.rtb || 1) !== (+S.rtBlock || 1)) return true; // réglage du moteur modifié
  const days = Object.keys(m.rt || {}).map(Number); if (!days.length) return false;
  const H = +S.updateHours || 0, M = (H > 0 ? Math.max(X <= 3 ? 1 : 2, Math.ceil(H / 24) + 1) : 2) + (+S.rtSpread || 1); // + jours d'étalement : l'ancien fichier doit tenir pendant le déploiement // le fichier doit tenir jusqu'à la prochaine vérification (+1 jour)
  const d = new Date(Date.now() + M * 864e5), lim = d.getUTCFullYear() * 10000 + (d.getUTCMonth() + 1) * 100 + d.getUTCDate();
  if (X === 0) return false; // « Total » : couvre tout le calendrier du GTFS, refait seulement quand le GTFS change
  return (m.rtEnd || Math.max(...days)) < lim;
}
async function refreshInner(env, f, force) {
  { const S = await getSettings(env); f = { ...f, rtDays: S.rtDays ?? 7, rtBlock: +S.rtBlock || 1, rtSpread: +S.rtSpread || 1, slim: S.slim !== false, how: force ? 'manuel' : 'auto' }; }
  const prog = progressOf(env, f);
  // Fichier importé à la main : déjà dans R2, on l'indexe seulement
  if (f.uploaded) {
    if (!(await env.BUCKET.head('gtfs/' + f.id + '.zip'))) return { id: f.id, status: 'erreur fichier importé introuvable dans R2' };
    const m = JSON.parse((await env.CFG.get('meta:' + f.id)) || '{}');
    const cur = await env.BUCKET.get(`idx/${f.id}/meta.json`);
    const curM = cur ? await cur.json().catch(() => null) : null;
    const zipHead = await env.BUCKET.head('gtfs/' + f.id + '.zip').catch(() => null);
    const zipTag = zipHead ? (zipHead.httpEtag || '') + ':' + (zipHead.size || 0) : null;
    /* v381 : fichier importé inchangé (même empreinte R2) = pas de réindexation ;
       remplacé à la main = empreinte différente, réindexé même sans forçage. */
    if (!force && m.indexed && (!m.zipTag || m.zipTag === zipTag) && curM && curM.fmt === INDEX_FMT && curM.agencies && Object.keys(curM.agencies).length && !(await rtStale(env, f.id))) return { id: f.id, status: 'inchangé' };
    await prog(16, 'Indexation du fichier importé');
    const stats = await buildIndex(env.BUCKET, f, prog);
    await env.CFG.put('meta:' + f.id, JSON.stringify({ indexed: true, zipTag, updated: m.updated || new Date().toISOString() }));
    return { id: f.id, status: 'indexé (fichier importé)', ...stats };
  }
  await prog(2, 'Téléchargement du fichier', null, { phase: 'téléchargement' });
  if (/gbfs|gbfs\.json|free_bike|station_information/i.test(f.id + ' ' + f.url)) return { id: f.id, status: 'ignorée : ce n’est pas un GTFS (vélos / GBFS)' };
  const metaKey = 'meta:' + f.id;
  const meta = force ? {} : JSON.parse((await env.CFG.get(metaKey)) || '{}');
  const h = { 'User-Agent': 'BusDirect-GTFS-sync' };
  // zip supprimé après indexation : si l'index doit être refait, on retélécharge le fichier complet
  let needZip = false;
  const stale = await rtStale(env, f.id);
  if (meta.nozip) needZip = stale;
  if (meta.etag && !needZip) h['If-None-Match'] = meta.etag;
  if (meta.lastModified && !needZip) h['If-Modified-Since'] = meta.lastModified;
  const [fu, fh] = withAuth(f, f.url, h);
  const r = await fetch(fu, { headers: fh, redirect: 'follow' });
  if (r.status === 401 || r.status === 403) return { id: f.id, status: 'erreur ' + r.status + ' : clé API manquante ou refusée' };
  if (r.status === 304) {
    const m = await env.BUCKET.get(`idx/${f.id}/meta.json`);
    if (m && (await m.json()).fmt === INDEX_FMT && !stale) return { id: f.id, status: 'inchangé' };
  }
  if (r.status === 304 && !meta.nozip) { const stats = await buildIndex(env.BUCKET, f, prog); return { id: f.id, status: 'indexé', ...stats }; }
  if (r.status === 304) return { id: f.id, status: 'inchangé' };
  if (!r.ok) return { id: f.id, status: 'erreur ' + r.status };
  // R2 exige une longueur connue : flux de longueur fixe si le serveur la donne, sinon lecture complète
  const len = +r.headers.get('Content-Length') || 0, enc = r.headers.get('Content-Encoding');
  let body;
  if (len && !enc && typeof FixedLengthStream !== 'undefined') { const fl = new FixedLengthStream(len); r.body.pipeTo(fl.writable); body = fl.readable; }
  else if (typeof process !== 'undefined' && process.versions?.node) {
    // GitHub Actions : téléchargement par morceaux avec progression (Mo reçus / total)
    let rAlt = null;
    // gros fichier : 8 connexions en parallèle (morceaux Range), beaucoup plus rapide
    if (len > 30e6 && /bytes/i.test(r.headers.get('Accept-Ranges') || '') && !enc) {
      try { r.body.cancel().catch(() => {}); const P = 8, sz = Math.ceil(len / P), out = new Uint8Array(len); let got = 0, last = 0;
        await Promise.all(Array.from({ length: P }, async (_, k) => { let a = k * sz; const z = Math.min(len, a + sz) - 1;
          for (let t = 0; a <= z; t++) { if (t > 6) throw new Error('morceau ' + k + ' : trop de coupures');
            try { const [u2, h2] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-GTFS-sync', Range: `bytes=${a}-${z}` }); const r2 = await fetch(u2, { headers: h2, redirect: 'follow' });
              if (r2.status !== 206) throw new Error('reprise impossible (' + r2.status + ')'); const rd2 = r2.body.getReader();
              for (;;) { const { done, value } = await rd2.read(); if (done) break; out.set(value, a); a += value.length; got += value.length;
                if (Date.now() - last > 3000) { last = Date.now(); prog(2 + Math.round((got / len) * 13), 'Téléchargement ' + Math.round(got / 1e6) + ' / ' + Math.round(len / 1e6) + ' Mo (8 connexions)').catch(() => {}); } }
            } catch (e) { if (/reprise impossible/.test(e.message)) throw e; await new Promise((ok) => setTimeout(ok, 2000 * (t + 1))); } } }));
        body = Buffer.from(out.buffer); await prog(15, 'Envoi vers R2 (' + Math.round(len / 1e6) + ' Mo)');
      } catch (e) { console.log(f.id + ' : téléchargement parallèle impossible (' + e.message + '), téléchargement simple'); body = null;
        const [u3, h3] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-GTFS-sync' }); rAlt = await fetch(u3, { headers: h3, redirect: 'follow' }); } }
    if (!body) {
    // connexion coupée par le serveur (« terminated ») : on reprend là où on en était (Range), jusqu'à 5 fois
    const chunks = []; let got = 0, last = 0, rd = (rAlt || r).body.getReader(), tries = 0;
    for (;;) { let x; try { x = await rd.read(); } catch (e) {
        if (++tries > 5) throw new Error('téléchargement interrompu par le serveur (' + (e.message || e) + '), réessaie plus tard');
        await new Promise((ok) => setTimeout(ok, 3000 * tries)); await prog(2, 'Connexion coupée, reprise (' + tries + '/5) à ' + Math.round(got / 1e6) + ' Mo').catch(() => {});
        const [fu2, fh2] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-GTFS-sync', ...(got ? { Range: 'bytes=' + got + '-' } : {}) });
        const r2 = await fetch(fu2, { headers: fh2, redirect: 'follow' });
        if (r2.status === 206) rd = r2.body.getReader(); else if (r2.ok) { chunks.length = 0; got = 0; rd = r2.body.getReader(); } else throw new Error('reprise du téléchargement : erreur ' + r2.status);
        continue; }
      const { done, value } = x; if (done) break; chunks.push(value); got += value.length;
      if (Date.now() - last > 3000) { last = Date.now(); await prog(2 + (len ? Math.round((got / len) * 13) : 7), 'Téléchargement ' + Math.round(got / 1e6) + (len ? ' / ' + Math.round(len / 1e6) : '') + ' Mo').catch((e) => { if (e instanceof Cancelled) throw e; }); } }
    body = Buffer.concat(chunks.map((c) => Buffer.from(c.buffer, c.byteOffset, c.byteLength)));
    await prog(15, 'Envoi vers R2 (' + Math.round(body.length / 1e6) + ' Mo)');
    }
  }
  else body = await r.arrayBuffer();
  if (!(len || body.byteLength)) return { id: f.id, status: 'erreur fichier vide' };
  /* v381 : empreinte du zip fournisseur. Beaucoup de fournisseurs ignorent ETag /
     If-Modified-Since et renvoient le même fichier en 200 : si l'empreinte est celle
     déjà indexée, le moteur est à jour et agencies présents, on saute l'indexation
     (le forçage manuel, pending ou BD_FORCE, passe outre). */
  let zipHash = null;
  if (body && body.byteLength && typeof crypto !== 'undefined' && crypto.subtle) {
    try { const d = await crypto.subtle.digest('SHA-256', body); zipHash = [...new Uint8Array(d)].map((x) => x.toString(16).padStart(2, '0')).join(''); } catch {}
  }
  if (!force && zipHash && meta.zipHash === zipHash && !stale) {
    const m = await env.BUCKET.get(`idx/${f.id}/meta.json`).catch(() => null);
    const mm = m ? await m.json().catch(() => null) : null;
    if (mm && mm.fmt === INDEX_FMT && mm.agencies && Object.keys(mm.agencies).length) {
      await env.CFG.put(metaKey, JSON.stringify({ ...meta, etag: r.headers.get('ETag') || meta.etag, lastModified: r.headers.get('Last-Modified') || meta.lastModified, zipHash, nozip: true }));
      console.log(f.id + ' : zip inchangé (empreinte identique), indexation sautée');
      return { id: f.id, status: 'inchangé' };
    }
  }
  await env.BUCKET.put('gtfs/' + f.id + '.zip', body, {
    httpMetadata: { contentType: 'application/zip' },
    customMetadata: { source: f.url, license: f.license || '', attribution: f.attribution || '' },
  });
  await env.CFG.put(metaKey, JSON.stringify({
    etag: r.headers.get('ETag'),
    lastModified: r.headers.get('Last-Modified'),
    zipHash, /* v381 */
    updated: new Date().toISOString(),
  }));
  await prog(16, 'Fichier enregistré, indexation…', null, { phase: 'indexation' });
  const stats = await buildIndex(env.BUCKET, f, prog);
  // Le zip n'est plus utile une fois indexé (il sera retéléchargé à la prochaine mise à jour) : on libère la place dans R2
  await env.CFG.put(metaKey, JSON.stringify({ etag: r.headers.get('ETag'), lastModified: r.headers.get('Last-Modified'), zipHash, updated: new Date().toISOString(), nozip: true })); /* v381 : empreinte gardée pour sauter la prochaine indexation si le zip est identique */
  return { id: f.id, status: 'mis à jour', dropZip: true, ...stats };
}

// Traitement par petits lots : quelques sources par exécution (limites de Cloudflare).
// Le cron relance un lot chaque minute jusqu'à ce que tout soit à jour.
// Taille du lot réglable avec la variable d'environnement BATCH, 10 par défaut.
const MAX_RUN_MS = 50e3;
// Fréquence de mise à jour automatique choisie dans sources.html (heures ; 0 = jamais). Défaut : chaque jour.
let setCache = null; /* v381 : réglages Sources relus au plus toutes les 15 s pendant un lot */
export async function getSettings(env) {
  if (setCache && Date.now() - setCache.at < 15000) return setCache.v;
  const v = { updateHours: 24, rtDays: 7, rtBlock: 1, rtSpread: 1, ...JSON.parse((await env.CFG.get('settings')) || '{}') };
  setCache = { at: Date.now(), v }; return v;
}
export async function runBatch(env, opt = {}) {
  const BATCH = opt.batch || +env.BATCH || 10, t0 = Date.now(), MAX_MS = opt.maxMs || MAX_RUN_MS;
  // Verrou : évite que deux exécutions traitent les mêmes sources en même temps
  const lock = +((await env.CFG.get('lock')) || 0);
  if (Date.now() - lock < 3 * 60e3) return [];
  await env.CFG.put('lock', String(Date.now()));
  const feeds = (await getConfig(env)).filter((f) => f.kind === 'static');
  const st = await getStatus(env), pending = JSON.parse((await env.CFG.get('pending')) || '[]');
  const now = Date.now(), byId = new Map(feeds.map((f) => [f.id, f]));
  const S = await getSettings(env);
  console.log('Réglages Sources : mise à jour ' + (+S.updateHours ? 'toutes les ' + S.updateHours + ' h' : 'manuelle') + ', validité du moteur ' + ((S.rtDays ?? 7) === 0 ? 'totale' : (S.rtDays ?? 7) + ' jours') + ', morceau téléphone ' + (+S.rtBlock || 1) + ' jour(s)');
  const hrs = +S.updateHours || 0, MAX_AGE = hrs > 0 ? (hrs - 0.5) * 3600e3 : 0; // ½ h de marge (passage horaire)
  const todo = opt.forceAll ? feeds.map((f) => f.id) /* v381 : forçage manuel (workflow, force=oui) : tout, même inchangé */ : [...new Set([...pending.filter((id) => byId.has(id)),
    ...feeds.filter((f) => !st[f.id]).map((f) => f.id),
    ...feeds.filter((f) => st[f.id] && !st[f.id].running && st[f.id].fmt !== INDEX_FMT && !/^erreur/.test(st[f.id].status || '')).map((f) => f.id), // ancien format d'index
    ...feeds.filter((f) => st[f.id] && !st[f.id].running && st[f.id].fmt === INDEX_FMT && st[f.id].search == null && !/^erreur/.test(st[f.id].status || '')).map((f) => f.id), // fichier de recherche des arrêts à créer
    ...feeds.filter((f) => st[f.id]?.running && (st[f.id].beat ? now - +new Date(st[f.id].beat) > 10 * 60e3 : now - +new Date(st[f.id].startedAt) > 60 * 60e3)).map((f) => f.id), // interrompues (plus de nouvelles depuis 10 min)
    ...feeds.filter((f) => MAX_AGE > 0 && st[f.id] && now - +new Date(st[f.id].at) > MAX_AGE).sort((a, b) => +new Date(st[a.id].at) - +new Date(st[b.id].at)).map((f) => f.id)])];
  const lot = todo.slice(0, BATCH), res = [];
  const P = progHub(env); P.phase = 'indexation'; P.startedAt = Date.now(); P.items = {};
  for (const id of lot) P.items[id] = { name: byId.get(id)?.name || id, state: 'queued', pct: 0, step: 'En attente', phase: 'attente', updatedAt: Date.now() };
  if (lot.length) { P._dirty = true; await P.flush(true); }
  /* v381 : sources en parallèle, limite prudente (2 par défaut sur GitHub, 3 max).
     Les gros fichiers (> 30 Mo) restent sérialisés dans gtfs.js (heavyChain),
     donc au plus un gros moteur en mémoire à la fois. */
  const done = [], PAR = Math.max(1, Math.min(3, +opt.parallel || +env.PARALLEL || 1)); let next = 0;
  const lane = async () => {
    while (next < lot.length) {
      if (Date.now() - t0 > MAX_MS) return; // le reste passera au prochain passage
      if (+((await env.CFG.get('stop')) || 0) > t0) return; // arrêt demandé depuis sources.html
      const id = lot[next++];
      const r = await refreshOne(env, byId.get(id), !!opt.forceAll || pending.includes(id)); res.push(r); done.push(id);
      const err = /^erreur/.test(r.status || '');
      await P.set(id, { state: err ? 'error' : 'done', pct: 100, step: r.status, phase: err ? 'erreur' : 'terminé', endedAt: Date.now() }, true);
    }
  };
  await Promise.all([...Array(Math.min(PAR, lot.length || 1))].map(lane));
  const left = JSON.parse((await env.CFG.get('pending')) || '[]').filter((id) => !done.includes(id));
  await env.CFG.put('lock', '0');
  await env.CFG.put('pending', JSON.stringify(left));
  const prev = JSON.parse((await env.CFG.get('lastRun')) || 'null');
  if (res.length) await env.CFG.put('pub_pending', '1'); /* v335 : publication seulement après une indexation due (fréquence Sources), pas à chaque passage horaire (Chris) */
  P.phase = res.length ? 'publication' : 'terminé'; P._dirty = true; await P.flush(true);
  await env.CFG.put('lastRun', JSON.stringify({ at: new Date().toISOString(), res, remaining: Math.max(0, todo.length - done.length), batch: BATCH, by: opt.by || 'github', prev: prev?.at || null }));
  return res;
}
// Efface peu à peu les index des sources supprimées (limites de Cloudflare)
export async function emptyTrash(env, max = 400) {
  const trash = JSON.parse((await env.CFG.get('trash')) || '[]');
  let ops = 0;
  while (trash.length && ops < max) {
    const l = await env.BUCKET.list({ prefix: `idx/${trash[0]}/`, limit: 1000 }); ops++;
    if (!l.objects.length) { trash.shift(); continue; }
    await env.BUCKET.delete(l.objects.map((o) => o.key)); ops++;
  }
  await env.CFG.put('trash', JSON.stringify(trash));
}
// Suppression de tous les .json de R2 (faite par GitHub Actions : pas de limite)
// 🗑️ Nettoyage : tous les index (.json), toutes les copies temps réel, les fichiers GTFS des sources supprimées
// et tout fichier inconnu. Seuls restent la configuration, les GTFS des sources installées et la base d'adresses.
export async function purgeJson(env) {
  const cfg = await getConfig(env), installed = new Set(cfg.map((f) => f.id));
  const doomed = (k) => k.startsWith('idx/') || k.startsWith('rt/') || (k.startsWith('gtfs/') && !installed.has(k.slice(5).replace(/\.zip$/, ''))) || !/^(cfg|gtfs|geo)\//.test(k);
  let deleted = 0, cursor; const batch = [];
  do {
    const l = await env.BUCKET.list({ cursor, limit: 1000 });
    for (const o of l.objects) if (doomed(o.key)) batch.push(o.key);
    cursor = l.truncated ? l.cursor : null;
  } while (cursor);
  for (let i = 0; i < batch.length; i += 1000) { await env.BUCKET.delete(batch.slice(i, i + 1000)); deleted += Math.min(1000, batch.length - i); }
  const ids = cfg.filter((f) => f.kind === 'static').map((f) => f.id);
  await locked(async () => { const st = await getStatus(env); ids.forEach((id) => delete st[id]); await env.CFG.put('status', JSON.stringify(st)); });
  await env.CFG.put('rt_state', '{}'); await env.CFG.put('storage_cache', '');
  await env.CFG.put('trash', '[]'); await env.CFG.put('purged_at', String(Date.now())); await env.CFG.put('purge', '0');
  if (ids.length) await queue(env, ids);
  return deleted;
}
// Fichiers GTFS (.zip) des sources qui ne sont plus installées : supprimés (ex. réenvoyés par une indexation déjà en cours)
export async function sweepGtfs(env) {
  const installed = new Set((await getConfig(env)).map((f) => f.id)), doomed = []; let cursor;
  do { const l = await env.BUCKET.list({ prefix: 'gtfs/', cursor, limit: 1000 });
    for (const o of l.objects) { const id = o.key.slice(5).replace(/\.zip$/, ''); if (!installed.has(id)) doomed.push(o.key); }
    cursor = l.truncated ? l.cursor : null; } while (cursor);
  for (let i = 0; i < doomed.length; i += 1000) await env.BUCKET.delete(doomed.slice(i, i + 1000));
  if (doomed.length) await env.CFG.put('storage_cache', '').catch(() => {});
  return doomed.length;
}
// Tâches de ménage demandées depuis sources.html (appelé souvent par GitHub Actions)
export async function housekeeping(env, log = () => {}) {
  const g = await sweepGtfs(env).catch(() => 0); if (g) log(`🗑️ ${g} fichier(s) GTFS de sources supprimées effacé(s)`);
  if (+((await env.CFG.get('purge')) || 0)) { const n = await purgeJson(env); log(`🗑️ ${n} fichier(s) supprimé(s) (index, copies temps réel, fichiers orphelins)`); }
  const t = JSON.parse((await env.CFG.get('trash')) || '[]');
  if (t.length) { await emptyTrash(env, 1e9); log(`Fichiers R2 effacés pour ${t.length} source(s) supprimée(s)`); }
}

// Après indexation : suppression de tout ce qui n'est plus référencé sur R2.
// Gardés : configuration, GTFS des sources installées, index annoncés par chaque meta.json
// (moteur courant + étalement rtPrev), pays et fichiers annoncés par geo/index.json et les
// manifestes, copies temps réel des flux installés, listes publiques. Si une référence est
// illisible, on ne touche à rien dans son périmètre (jamais de suppression à l'aveugle).
async function readJsonMaybe(B, k) {
  const o = await B.get(k).catch(() => null); if (!o) return null;
  let u = new Uint8Array(await o.arrayBuffer());
  const enc = o.httpMetadata?.contentEncoding || '';
  try {
    /* v317 : même piège que publish.js — corps déjà décompressé par le client R2,
       en-tête br conservé : ne pas décompresser un JSON déjà en clair. */
    if (u[0] === 0x7b || u[0] === 0x5b) { /* déjà en clair */ }
    else if (u[0] === 0x1f && u[1] === 0x8b) { const { gunzipSync } = await import('node:zlib'); u = gunzipSync(u); }
    else if (enc === 'br') { const { brotliDecompressSync } = await import('node:zlib'); u = brotliDecompressSync(u); }
    return JSON.parse(new TextDecoder().decode(u));
  } catch { return null; }
}
export async function cleanOrphans(env, log = () => {}) {
  const B = env.BUCKET, cfg = await getConfig(env);
  const statics = cfg.filter((f) => f.kind === 'static'), rts = cfg.filter((f) => f.kind === 'rt');
  const keep = new Set(['pub/feeds.json', 'pub/search.json', 'pub/start.json', 'pub/usage.json', 'geo/index.json', 'geo/EU/colors.json', 'rt/all.pb.gz', 'rt/index.json']); // temps réel groupé (mode GitHub) : jamais balayé
  const keepPrefix = ['cfg/', 'pub/country/', 'pub/region/']; /* groupés par pays v314 */ // configuration privée : jamais balayée (sauf meta: ci-dessous)
  for (const f of cfg) keep.add(`gtfs/${f.id}.zip`);
  for (const f of rts) keep.add(`rt/${f.id}.pb`);
  const H = (v) => (v == null ? [] : typeof v === 'string' ? [v] : Array.isArray(v) ? v : Object.values(v));
  const metas = new Map(); /* v381 : meta lus en parallèle (4 à la fois), plus en série */
  { let nx = 0; await Promise.all([...Array(Math.min(4, statics.length || 1))].map(async () => { while (nx < statics.length) { const f = statics[nx++]; metas.set(f.id, await readJsonMaybe(B, `idx/${f.id}/meta.json`)); } })); }
  for (const f of statics) {
    const m = metas.get(f.id);
    if (!m) { keepPrefix.push(`idx/${f.id}/`); continue; } // pas encore indexée ou meta illisible : on garde tout
    keep.add(`idx/${f.id}/meta.json`); keep.add(`idx/${f.id}/search.json`);
    const hashes = new Set();
    for (const kind of Object.values(m.h || {})) for (const h of H(kind)) hashes.add(String(h).split('@')[0]);
    for (const v of [...H(m.rt), ...H(m.rtPrev)]) for (const h of H(v)) hashes.add(String(h).split('@')[0]);
    if (m.rtBase) hashes.add(String(m.rtBase).split('@')[0]);
    for (const [hf, pack] of Object.entries(m.rtPacks || {})) { hashes.add(hf); for (const one of pack.one || []) if (one.h) hashes.add(one.h); }
    for (const h of hashes) keep.add(`idx/${f.id}/o/${h}.json`);
  }
  const geoIndex = await readJsonMaybe(B, 'geo/index.json');
  if (!geoIndex?.countries) keepPrefix.push('geo/');
  else for (const cc of Object.keys(geoIndex.countries)) {
    if (cc === 'EU') continue;
    const man = await readJsonMaybe(B, `geo/${cc}/manifest.json`);
    if (!man) { keepPrefix.push(`geo/${cc}/`); continue; }
    keep.add(`geo/${cc}/manifest.json`);
    for (const h of Object.values(man.shards || {})) keep.add(`geo/${cc}/o/${h}.json`);
    if (man.engine?.h) keep.add(`geo/${cc}/o/${man.engine.h}.bin`);
    for (const f of statics) if (String(f.country || '').toUpperCase() === cc) { keep.add(`geo/${cc}/pfaedle/${f.id}/shapes-index.json.br`); keepPrefix.push(`geo/${cc}/pfaedle/${f.id}/reg/`); } // tracés pfaedle : jamais balayés tant que la source est installée
    for (const r of Object.values(man.engine?.reg || {})) if (r.h) keep.add(`geo/${cc}/o/${r.h}.bin`);
  }
  const installed = new Set(cfg.map((f) => f.id)), doomed = [];
  let cursor, bytes = 0;
  do {
    const l = await B.list({ cursor, limit: 1000 });
    for (const o of l.objects) {
      const k = o.key;
      if (keep.has(k) || keepPrefix.some((pre) => k.startsWith(pre) && !(pre === 'cfg/' && k.startsWith('cfg/meta:') && !installed.has(k.slice(9))))) continue;
      doomed.push(k); bytes += o.size || 0;
    }
    cursor = l.truncated ? l.cursor : null;
  } while (cursor);
  for (let i = 0; i < doomed.length; i += 1000) await B.delete(doomed.slice(i, i + 1000));
  if (doomed.length) log(`🧹 Nettoyage R2 : ${doomed.length} fichier(s) orphelin(s) supprimé(s) (${(bytes / 1e6).toFixed(1)} Mo libérés)`);
  return { deleted: doomed.length, bytes };
}

export async function queue(env, ids) {
  const p = JSON.parse((await env.CFG.get('pending')) || '[]');
  await env.CFG.put('pending', JSON.stringify([...new Set([...ids, ...p])]));
}

