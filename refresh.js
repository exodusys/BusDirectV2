export const INDEX_FMT = 17; /* v498 : blocs Brotli plus fins dans les morceaux moteur, réindexation une fois */ /* v480 : bumpé pour réindexer une fois toutes les sources et recalculer les modes (téléphérique/funiculaire v479), même zip inchangé */
// Logique de téléchargement / indexation, exécutée par GitHub Actions.
import { buildSearch, buildIndex } from './gtfs.js';
import { withAuth } from './auth.js';

// Configuration rangée dans R2 (aucun espace KV à créer)
export const r2kv = (B) => ({
  get: async (k) => { const o = await B.get('cfg/' + k); return o ? o.text() : null; },
  put: (k, v) => B.put('cfg/' + k, v),
});
export const withCfg = (env) => (env.CFG ? env : { ...env, CFG: r2kv(env.BUCKET) });

/* v384 : configuration partagée 15 s dans les processus d'indexation/publication
   (env._bdCache, posé par les lanceurs GitHub) : les lectures répétées de cfg/feeds
   (progression, ménage, publication, geo) ne repartent plus sur R2 à chaque fois.
   Hors indexeur (Worker), lecture directe inchangée. Une suppression invalide. */
let cfgCache = null, cfgPromise = null, cfgGen = 0;
export async function getConfig(env) {
  if (!env._bdCache) return JSON.parse((await env.CFG.get('feeds')) || '[]');
  if (cfgCache && Date.now() - cfgCache.at < 15000) return cfgCache.v;
  if (cfgPromise) return cfgPromise;
  const gen = cfgGen;
  cfgPromise = (async () => { const v = JSON.parse((await env.CFG.get('feeds')) || '[]');
    if (gen === cfgGen) cfgCache = { at: Date.now(), v }; return v; })()
    .finally(() => { cfgPromise = null; });
  return cfgPromise;
}
const cfgInvalidate = (v) => { cfgGen++; cfgPromise = null; cfgCache = v ? { at: Date.now(), v } : null; };
/* v384 : suppressions par lots de 1000 (limite R2), 4 lots en parallèle au lieu d'en série */
export async function deleteKeys(B, keys, pool = 4) {
  keys = [...new Set([].concat(keys))];
  const lots = []; for (let i = 0; i < keys.length; i += 1000) lots.push(keys.slice(i, i + 1000));
  let nx = 0;
  await Promise.all([...Array(Math.min(pool, lots.length || 1))].map(async () => { while (nx < lots.length) await B.delete(lots[nx++]); }));
  return keys.length;
}
/* v384 : meta partagés dans le processus (env) : idx/<id>/meta.json et cfg/meta:<id>
   lus une seule fois, réutilisés par rtStale, la publication, le ménage et la fin
   d'étalement. Invalidés/réécrits à chaque écriture connue (buildIndex, combine,
   cleanSpread) pour ne jamais servir un meta périmé dans la même exécution. */
export const getIdxMeta = (env, id) => {
  const c = env._metaCache ||= new Map();
  if (!c.has(id)) c.set(id, readJsonMaybe(env.BUCKET, `idx/${id}/meta.json`));
  return c.get(id);
};
export const setIdxMeta = (env, id, meta) => { (env._metaCache ||= new Map()).set(id, Promise.resolve(meta)); };
export const dropIdxMeta = (env, id) => { env._metaCache?.delete(id); };
export const getCfgMeta = (env, id) => {
  const c = env._cfgMetaCache ||= new Map();
  if (!c.has(id)) c.set(id, env.CFG.get('meta:' + id).then((v) => JSON.parse(v || '{}')).catch(() => ({})));
  return c.get(id);
};
export async function putCfgMeta(env, id, meta) {
  (env._cfgMetaCache ||= new Map()).set(id, Promise.resolve(meta));
  await env.CFG.put('meta:' + id, JSON.stringify(meta));
}

// Télécharge un GTFS statique seulement s'il a changé (ETag / Last-Modified)
// État de toutes les sources dans un seul fichier (lecture rapide de /feeds)
export async function getStatus(env) { return JSON.parse((await env.CFG.get('status')) || '{}'); }
// Verrou en mémoire : les écritures du fichier d'état ne se marchent pas dessus quand plusieurs sources tournent en parallèle
let chain = Promise.resolve();
const locked = (fn) => { const p = chain.then(fn, fn); chain = p.catch(() => {}); return p; };
const stPend = new Map(), stLast = new Map(); /* v384 : statut de progression coalescé (voir progressOf) */
export async function setStatus(env, id, val) {
  const pend = stPend.get(id); if (pend) { clearTimeout(pend.timer); pend.cancelled = true; stPend.delete(id); } /* le statut final remplace la progression en attente */
  stLast.delete(id);
  return locked(async () => {
    const st = await getStatus(env);
    if (val === null) delete st[id]; else st[id] = val;
    await env.CFG.put('status', JSON.stringify(st));
  });
}
// Suppression : la source quitte la configuration, ses fichiers R2 partent à la corbeille
export async function deleteFeeds(env, ids) {
  ids = new Set(ids); cfgInvalidate(); /* v384 */
  const cfg = await getConfig(env);
  const kept = cfg.filter((f) => !ids.has(f.id));
  await env.CFG.put('feeds', JSON.stringify(kept)); cfgInvalidate(kept);
  for (const id of ids) { dropIdxMeta(env, id); env._cfgMetaCache?.delete(id);
    const pend = stPend.get(id); if (pend) { clearTimeout(pend.timer); pend.cancelled = true; stPend.delete(id); } stLast.delete(id); }
  await locked(async () => { const st = await getStatus(env); ids.forEach((id) => delete st[id]); await env.CFG.put('status', JSON.stringify(st)); });
  const pend = JSON.parse((await env.CFG.get('pending')) || '[]').filter((id) => !ids.has(id));
  await env.CFG.put('pending', JSON.stringify(pend));
  // Tous les fichiers de la source : GTFS, métadonnées, index (le reste du dossier idx/ est vidé par emptyTrash), recherche, copie temps réel
  const keys = [...ids].flatMap((id) => ['gtfs/' + id + '.zip', 'cfg/meta:' + id, 'idx/' + id + '/meta.json', 'idx/' + id + '/search.json', 'rt/' + id + '.pb']);
  const rts = JSON.parse((await env.CFG.get('rt_state')) || '{}'); let rtChanged = false;
  for (const id of ids) if (rts[id]) { delete rts[id]; rtChanged = true; }
  if (rtChanged) await env.CFG.put('rt_state', JSON.stringify(rts));
  await deleteKeys(env.BUCKET, keys); /* v384 */
  const trash = JSON.parse((await env.CFG.get('trash')) || '[]');
  await env.CFG.put('trash', JSON.stringify([...new Set([...trash, ...ids])]));
  await sweepGtfs(env).catch(() => {});
  return ids.size;
}
/* v384 : liste des sources partagée (getConfig, 15 s en indexation) ; une
   suppression est vue au plus 15 s plus tard, comme en v381. */
const stillInstalled = async (env, id) => (await getConfig(env)).some((f) => f.id === id);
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
  if (!/^erreur/.test(res.status || '') && (res.stops != null || !search || (res.status !== 'inchangé' && !(await env.BUCKET.head('idx/' + f.id + '/search.json'))))) /* v447 : inchangé + recherche connue = aucun repassage */ {
    try { search = await buildSearch(env.BUCKET, f); } catch (e) { console.log('Recherche ' + f.id + ' : ' + e.message); }
  }
  // Le zip n'est plus utile une fois l'index et la recherche faits (retéléchargé à la prochaine mise à jour)
  if (res.dropZip) { await env.BUCKET.delete(['gtfs/' + f.id + '.zip']).catch(() => {}); delete res.dropZip; }
  const m = await getCfgMeta(env, f.id); /* v384 : meta partagé */
  await setStatus(env, f.id, { ...res, search, at: res.status === 'inchangé' && st0?.at ? st0.at : new Date().toISOString(), /* v447 : inchangé ne change pas la signature publication */ updated: m.updated || null, running: false, pct: 100, fmt: res.stops != null ? INDEX_FMT : st0?.fmt });
  return res;
}
/* v382 : progression détaillée, écrite par l'indexeur dans UN fichier cfg/progress.
   v384 : au plus une écriture toutes les 10 s (dernière valeur seulement),
   immédiate au démarrage/fin/erreur/changement de phase. Pourcentages mesurés
   (octets téléchargés, fichiers écrits, régions terminées), jamais extrapolés. */
export function progHub(env) {
  if (env._prog) return env._prog;
  const P = env._prog = { runId: Date.now().toString(36), startedAt: Date.now(), updatedAt: Date.now(), phase: 'indexation', items: {}, _last: 0, _timer: null, _dirty: false, _writing: null };
  const write = async () => {
    P._dirty = false; P._last = Date.now(); P.updatedAt = Date.now();
    const { _last, _timer, _dirty, _writing, flush, set, ...pub } = P;
    await env.CFG.put('progress', JSON.stringify(pub)).catch(() => {});
  };
  /* v384 : écritures coalescées à 10 s au plus, dernière valeur seulement, sans
     bloquer l'indexation (avant : 2,5 s et attente de l'écriture R2 dans le
     chemin critique, à chaque compteur). Forcé = démarrage/fin/erreur/changement
     de phase ou d'état : écrit tout de suite et attendu. */
  P.flush = async (force) => {
    if (!force) {
      if (!P._dirty || P._timer) return;
      const wait = Math.max(0, 10000 - (Date.now() - P._last));
      if (!wait && !P._writing) {
        P._writing = write().finally(() => { P._writing = null; if (P._dirty) P.flush(false).catch(() => {}); });
        return;
      }
      P._timer = setTimeout(() => { P._timer = null; P.flush(false).catch(() => {}); }, wait || 1000);
      return;
    }
    if (P._timer) { clearTimeout(P._timer); P._timer = null; }
    if (P._writing) await P._writing.catch(() => {});
    while (P._dirty) { P._writing = write().finally(() => { P._writing = null; }); await P._writing; }
  };
  P.set = (id, patch, force) => {
    const prev = P.items[id] || {};
    P.items[id] = { ...prev, ...patch, updatedAt: Date.now() }; P._dirty = true;
    const jump = (patch.state && prev.state && patch.state !== prev.state) || (patch.phase && prev.phase && patch.phase !== prev.phase);
    return P.flush(force || jump);
  };
  return P;
}
// Progression visible dans « Installées » pendant le traitement
export const progressOf = (env, f) => /* v384 : exporté pour le banc de mesure */ async (pct, step, w, detail) => {
  if (!(await stillInstalled(env, f.id))) throw new Cancelled('source supprimée'); // arrêt immédiat
  const P = progHub(env), cur = P.items[f.id] || {};
  await P.set(f.id, { kind: 'gtfs', country: String(f.country || '').toUpperCase(), name: f.name || f.id, state: 'running', pct: Math.max(cur.pct || 0, Math.min(99, Math.round(pct))), step, ...(w ? { written: w } : {}), ...(detail || {}), startedAt: cur.startedAt || Date.now() }); /* v445 : détail État par source/pays, taille écrite réelle */
  /* v384 : statut historique coalescé lui aussi : au plus une écriture R2 toutes
     les 10 s par source, dernière valeur seulement, hors chemin critique.
     Avant, chaque changement d'étape — donc chaque compteur dans le libellé
     (« régions 12/143 », « 340/900 Mo »…) — relisait et réécrivait cfg/status
     en série sous verrou, en bloquant l'indexation. Le statut final
     (setStatus) annule la progression en attente : jamais d'écrasement. */
  let pend = stPend.get(f.id);
  if (!pend) stPend.set(f.id, pend = { timer: null, cancelled: false, latest: null });
  pend.latest = { pct, step, w };
  if (!pend.timer) {
    const fire = () => {
      pend.timer = null;
      if (pend.cancelled || !pend.latest) return;
      const { pct, step, w } = pend.latest; pend.latest = null; stLast.set(f.id, Date.now());
      locked(async () => {
        if (pend.cancelled) return;
        const st = await getStatus(env), c = st[f.id] || {};
        if (c.running === false && c.pct === 100) return; /* déjà terminé : ne pas ressusciter */
        st[f.id] = { ...c, running: true, pct: Math.round(pct), step, at: c.at || new Date().toISOString(), startedAt: pct <= 5 || !c.running ? new Date().toISOString() : c.startedAt, beat: new Date().toISOString(), by: env.INDEXER_RUN || 'github', w: w || (pct < 60 ? undefined : c.w) };
        await env.CFG.put('status', JSON.stringify(st));
      }).catch(() => {});
    };
    const wait = Math.max(0, 10000 - (Date.now() - (stLast.get(f.id) || 0)));
    if (!wait) fire(); else pend.timer = setTimeout(fire, wait);
  }
};
// Horaires du moteur rapide bientôt épuisés (préparés jusqu'à J+7) : on refait l'index quand il reste moins de 2 jours
// J+X choisi dans Réglages : marge de 1 jour (X ≤ 3) ou 2 jours → index refait environ tous les X − 1 (ou X − 2) jours
async function rtStale(env, id) {
  const m = await getIdxMeta(env, id); if (!m) return true; /* v384 : meta partagé */
  if (m.fmt !== INDEX_FMT) return true;
  const S = await getSettings(env), X = S.rtDays ?? 7; if ((m.rtd ?? 7) !== X || (m.rtb || 1) !== (+S.rtBlock || 1)) return true; // réglage du moteur modifié
  const days = Object.keys(m.rt || {}).map(Number); if (!days.length) return false;
  const H = +S.updateHours || 0, M = (H > 0 ? Math.max(X <= 3 ? 1 : 2, Math.ceil(H / 24) + 1) : 2) + (+S.rtSpread || 1); // + jours d'étalement : l'ancien fichier doit tenir pendant le déploiement // le fichier doit tenir jusqu'à la prochaine vérification (+1 jour)
  const d = new Date(Date.now() + M * 864e5), lim = d.getUTCFullYear() * 10000 + (d.getUTCMonth() + 1) * 100 + d.getUTCDate();
  if (X === 0) return false; // « Total » : couvre tout le calendrier du GTFS, refait seulement quand le GTFS change
  return (m.rtEnd || Math.max(...days)) < lim;
}
/* v384 : délai d'inactivité sur les téléchargements fournisseur : un serveur qui
   ne répond plus (en-têtes ou corps) abandonne après 60 s sans données au lieu de
   bloquer le lot jusqu'au timeout du job ; chaque morceau reçu relance le délai,
   donc un gros fichier lent mais vivant n'est jamais coupé. */
const stall = (ms = 60000) => {
  const ac = new AbortController(); let t = null;
  const arm = () => { clearTimeout(t); t = setTimeout(() => ac.abort(new Error('délai dépassé : ' + Math.round(ms / 1000) + ' s sans données du fournisseur')), ms); };
  arm();
  return { signal: ac.signal, arm, stop: () => clearTimeout(t) };
};
const build = async (env, f, prog) => { /* v384 : meta partagé invalidé après écriture du nouvel index */
  try { return await buildIndex(env.BUCKET, f, prog); } finally { dropIdxMeta(env, f.id); }
};
async function refreshInner(env, f, force) {
  { const S = await getSettings(env); f = { ...f, rtDays: S.rtDays ?? 7, rtBlock: +S.rtBlock || 1, rtSpread: +S.rtSpread || 1, slim: S.slim !== false, how: force ? 'manuel' : 'auto' }; }
  const prog = progressOf(env, f);
  // Fichier importé à la main : déjà dans R2, on l'indexe seulement
  if (f.uploaded) {
    if (!(await env.BUCKET.head('gtfs/' + f.id + '.zip'))) return { id: f.id, status: 'erreur fichier importé introuvable dans R2' };
    const m = await getCfgMeta(env, f.id); /* v384 : meta partagés */
    const curM = await getIdxMeta(env, f.id);
    const zipHead = await env.BUCKET.head('gtfs/' + f.id + '.zip').catch(() => null);
    const zipTag = zipHead ? (zipHead.httpEtag || '') + ':' + (zipHead.size || 0) : null;
    /* v381 : fichier importé inchangé (même empreinte R2) = pas de réindexation ;
       remplacé à la main = empreinte différente, réindexé même sans forçage. */
    if (!force && m.indexed && m.zipTag && m.zipTag === zipTag /* v447 : déjà installé = saut immédiat, même bouton explicite ; empreinte absente = un passage pour l'enregistrer */ && curM && curM.fmt === INDEX_FMT && curM.agencies && Object.keys(curM.agencies).length && !(await rtStale(env, f.id))) return { id: f.id, status: 'inchangé' };
    await prog(16, 'Indexation du fichier importé');
    const stats = await build(env, f, prog);
    await putCfgMeta(env, f.id, { indexed: true, zipTag, updated: m.updated || new Date().toISOString() });
    return { id: f.id, status: 'indexé (fichier importé)', ...stats };
  }
  await prog(2, 'Vérification de l’empreinte', null, { phase: 'vérification' }); /* v447 */
  if (/gbfs|gbfs\.json|free_bike|station_information/i.test(f.id + ' ' + f.url)) return { id: f.id, status: 'ignorée : ce n’est pas un GTFS (vélos / GBFS)' };
  const meta = await getCfgMeta(env, f.id); /* v447 : même en manuel/forcé, l'empreinte installée est lue d'abord */
  const h = { 'User-Agent': 'BusDirect-GTFS-sync' };
  let needZip = false;
  const stale = await rtStale(env, f.id);
  if (meta.nozip) needZip = stale;
  const curMeta = await getIdxMeta(env, f.id);
  const installedOk = !stale && curMeta && curMeta.fmt === INDEX_FMT && curMeta.agencies && Object.keys(curMeta.agencies).length;
  /* v447 (Chris : déjà installé = sauter immédiatement au prochain fichier) :
     HEAD fournisseur avant tout téléchargement. ETag ou Last-Modified identique
     (+ taille si connue) et moteur valide = aucun GET, aucune indexation,
     même bouton Mettre à jour / Préparer / force=oui. */
  if (!force && installedOk && !needZip && (meta.etag || meta.lastModified)) { /* v480 : forçage manuel explicite = aucun saut inchangé */
    try {
      const [hu, hh] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-GTFS-sync' });
      const hr = await fetch(hu, { method: 'HEAD', headers: hh, redirect: 'follow', signal: AbortSignal.timeout(20000) });
      const et = hr.headers.get('ETag'), lm = hr.headers.get('Last-Modified'), cl = +hr.headers.get('Content-Length') || 0;
      const sameEtag = meta.etag && et && et === meta.etag;
      const sameLm = meta.lastModified && lm && lm === meta.lastModified && (!meta.zipLen || !cl || cl === meta.zipLen);
      if (hr.ok && (sameEtag || sameLm)) { console.log(f.id + ' : déjà installé (HEAD identique), sauté immédiatement'); return { id: f.id, status: 'inchangé' }; }
    } catch {}
  }
  if (meta.etag && !needZip && !force) h['If-None-Match'] = meta.etag;
  if (meta.lastModified && !needZip && !force) h['If-Modified-Since'] = meta.lastModified;
  const [fu, fh] = withAuth(f, f.url, h);
  const dl = stall(); /* v384 : timeout d'inactivité, relancé à chaque morceau */
  let r;
  try { r = await fetch(fu, { headers: fh, redirect: 'follow', signal: dl.signal }); }
  catch (e) { dl.stop(); throw e; }
  const early = (v) => { dl.stop(); return v; };
  if (r.status === 401 || r.status === 403) return early({ id: f.id, status: 'erreur ' + r.status + ' : clé API manquante ou refusée' });
  if (r.status === 304) {
    const m = await getIdxMeta(env, f.id); /* v384 : déjà lu par rtStale */
    if (!force && m && m.fmt === INDEX_FMT && !stale) return early({ id: f.id, status: 'inchangé' });
  }
  if (r.status === 304 && !meta.nozip) { dl.stop(); const stats = await build(env, f, prog); return { id: f.id, status: 'indexé', ...stats }; }
  if (r.status === 304 && !force) return early({ id: f.id, status: 'inchangé' });
  if (!r.ok) return early({ id: f.id, status: 'erreur ' + r.status });
  // R2 exige une longueur connue : flux de longueur fixe si le serveur la donne, sinon lecture complète
  const len = +r.headers.get('Content-Length') || 0, enc = r.headers.get('Content-Encoding');
  let body, zipHash = null; /* v384 : empreinte calculée pendant le téléchargement simple */
  if (len && !enc && typeof FixedLengthStream !== 'undefined') { dl.stop(); const fl = new FixedLengthStream(len); r.body.pipeTo(fl.writable); body = fl.readable; }
  else if (typeof process !== 'undefined' && process.versions?.node) {
    // GitHub Actions : téléchargement par morceaux avec progression (Mo reçus / total)
    let rAlt = null;
    // gros fichier : 8 connexions en parallèle (morceaux Range), beaucoup plus rapide
    if (len > 30e6 && /bytes/i.test(r.headers.get('Accept-Ranges') || '') && !enc) {
      try { r.body.cancel().catch(() => {}); const P = 8, sz = Math.ceil(len / P), out = new Uint8Array(len); let got = 0, last = 0;
        await Promise.all(Array.from({ length: P }, async (_, k) => { let a = k * sz; const z = Math.min(len, a + sz) - 1;
          for (let t = 0; a <= z; t++) { if (t > 6) throw new Error('morceau ' + k + ' : trop de coupures');
            const st2 = stall(); /* v384 : un morceau figé est repris, pas attendu indéfiniment */
            try { const [u2, h2] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-GTFS-sync', Range: `bytes=${a}-${z}` }); const r2 = await fetch(u2, { headers: h2, redirect: 'follow', signal: st2.signal });
              if (r2.status !== 206) throw new Error('reprise impossible (' + r2.status + ')'); const rd2 = r2.body.getReader();
              for (;;) { const { done, value } = await rd2.read(); if (done) break; st2.arm(); out.set(value, a); a += value.length; got += value.length;
                if (Date.now() - last > 3000) { last = Date.now(); prog(2 + Math.round((got / len) * 13), 'Téléchargement ' + Math.round(got / 1e6) + ' / ' + Math.round(len / 1e6) + ' Mo (8 connexions)', null, { phase: 'téléchargement', bytes: got, totalBytes: len }).catch(() => {}); } }
            } catch (e) { if (/reprise impossible/.test(e.message)) throw e; await new Promise((ok) => setTimeout(ok, 2000 * (t + 1))); } finally { st2.stop(); } } }));
        dl.stop(); body = Buffer.from(out.buffer); await prog(15, 'Envoi vers R2 (' + Math.round(len / 1e6) + ' Mo)', null, { phase: 'envoi R2', bytes: len, totalBytes: len });
      } catch (e) { console.log(f.id + ' : téléchargement parallèle impossible (' + e.message + '), téléchargement simple'); body = null;
        const [u3, h3] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-GTFS-sync' }); dl.arm(); try { rAlt = await fetch(u3, { headers: h3, redirect: 'follow', signal: dl.signal }); } catch (e) { dl.stop(); throw e; } } }
    if (!body) {
    // connexion coupée par le serveur (« terminated ») : on reprend là où on en était (Range), jusqu'à 5 fois
    /* v384 : tampon préalloué à la taille annoncée (plus de copie Buffer.concat ni
       de morceaux gardés en double) et empreinte SHA-256 incrémentale pendant la
       réception (plus de second passage sur tout le zip). Reprise Range = le
       hachage continue ; réponse 200 complète = tampon et hachage repartent à zéro.
       Taille inconnue ou dépassée : repli morceaux, même empreinte au final. */
    const { createHash } = await import('node:crypto');
    let hash = createHash('sha256');
    let out = len > 0 && !enc ? new Uint8Array(len) : null, chunks = out ? null : [];
    let got = 0, last = 0, rd = (rAlt || r).body.getReader(), tries = 0;
    dl.arm();
    for (;;) { let x; try { x = await rd.read(); } catch (e) {
        if (++tries > 5) { dl.stop(); throw new Error('téléchargement interrompu par le serveur (' + (e.message || e) + '), réessaie plus tard'); }
        await new Promise((ok) => setTimeout(ok, 3000 * tries)); await prog(2, 'Connexion coupée, reprise (' + tries + '/5) à ' + Math.round(got / 1e6) + ' Mo').catch(() => {});
        const [fu2, fh2] = withAuth(f, f.url, { 'User-Agent': 'BusDirect-GTFS-sync', ...(got ? { Range: 'bytes=' + got + '-' } : {}) });
        dl.arm();
        let r2; try { r2 = await fetch(fu2, { headers: fh2, redirect: 'follow', signal: dl.signal }); } catch (e) { dl.stop(); throw e; }
        if (r2.status === 206) rd = r2.body.getReader();
        else if (r2.ok) { got = 0; hash = createHash('sha256'); if (out) chunks = null; else chunks = []; rd = r2.body.getReader(); }
        else { dl.stop(); throw new Error('reprise du téléchargement : erreur ' + r2.status); }
        continue; }
      const { done, value } = x; if (done) break; dl.arm(); hash.update(value);
      if (out && got + value.length <= out.length) out.set(value, got);
      else { if (out) { chunks = [out.subarray(0, got)]; out = null; } chunks.push(value); }
      got += value.length;
      if (Date.now() - last > 3000) { last = Date.now(); await prog(2 + (len ? Math.round((got / len) * 13) : 7), 'Téléchargement ' + Math.round(got / 1e6) + (len ? ' / ' + Math.round(len / 1e6) : '') + ' Mo', null, { phase: 'téléchargement', bytes: got, totalBytes: len || null }).catch((e) => { if (e instanceof Cancelled) { dl.stop(); throw e; } }); } }
    dl.stop();
    body = out ? Buffer.from(out.buffer, 0, got) : Buffer.concat(chunks.map((c) => Buffer.from(c.buffer, c.byteOffset, c.byteLength)));
    zipHash = hash.digest('hex');
    await prog(15, 'Envoi vers R2 (' + Math.round(body.length / 1e6) + ' Mo)', null, { phase: 'envoi R2', bytes: body.length, totalBytes: body.length });
    }
  }
  else { try { body = await r.arrayBuffer(); } finally { dl.stop(); } }
  if (!(len || body.byteLength)) return { id: f.id, status: 'erreur fichier vide' };
  /* v381 : empreinte du zip fournisseur. Beaucoup de fournisseurs ignorent ETag /
     If-Modified-Since et renvoient le même fichier en 200 : si l'empreinte est celle
     déjà indexée, le moteur est à jour et agencies présents, on saute l'indexation
     (le forçage manuel, pending ou BD_FORCE, passe outre). */
  if (!zipHash && body && body.byteLength) { /* v384 : téléchargement parallèle ou Worker seulement */
    try {
      if (typeof process !== 'undefined' && process.versions?.node) {
        const { createHash } = await import('node:crypto'), hh = createHash('sha256'), u = new Uint8Array(body.buffer || body, body.byteOffset || 0, body.byteLength);
        for (let i = 0; i < u.length; i += 8 * 1024 * 1024) hh.update(u.subarray(i, i + 8 * 1024 * 1024));
        zipHash = hh.digest('hex');
      } else if (typeof crypto !== 'undefined' && crypto.subtle) {
        const d = await crypto.subtle.digest('SHA-256', body); zipHash = [...new Uint8Array(d)].map((x) => x.toString(16).padStart(2, '0')).join('');
      }
    } catch {}
  }
  if (!force && zipHash && meta.zipHash === zipHash && !stale) { /* v447 : empreinte identique = saut, même forcé */
    const mm = await getIdxMeta(env, f.id); /* v384 : meta partagé */
    if (mm && mm.fmt === INDEX_FMT && mm.agencies && Object.keys(mm.agencies).length) {
      await putCfgMeta(env, f.id, { ...meta, etag: r.headers.get('ETag') || meta.etag, lastModified: r.headers.get('Last-Modified') || meta.lastModified, zipHash, zipLen: len || body.byteLength || meta.zipLen || 0, nozip: true });
      console.log(f.id + ' : zip inchangé (empreinte identique), indexation sautée');
      return { id: f.id, status: 'inchangé' };
    }
  }
  await env.BUCKET.put('gtfs/' + f.id + '.zip', body, {
    httpMetadata: { contentType: 'application/zip' },
    customMetadata: { source: f.url, license: f.license || '', attribution: f.attribution || '' },
  });
  await putCfgMeta(env, f.id, {
    etag: r.headers.get('ETag'),
    lastModified: r.headers.get('Last-Modified'),
    zipHash, zipLen: len || body.byteLength || 0, /* v381/v447 */
    updated: new Date().toISOString(),
  });
  await prog(16, 'Fichier enregistré, indexation…', null, { phase: 'indexation' });
  const stats = await build(env, f, prog);
  // Le zip n'est plus utile une fois indexé (il sera retéléchargé à la prochaine mise à jour) : on libère la place dans R2
  await putCfgMeta(env, f.id, { etag: r.headers.get('ETag'), lastModified: r.headers.get('Last-Modified'), zipHash, zipLen: len || body.byteLength || 0, updated: new Date().toISOString(), nozip: true }); /* v381 : empreinte gardée pour sauter la prochaine indexation si le zip est identique */
  return { id: f.id, status: 'mis à jour', dropZip: true, ...stats };
}

// Traitement par petits lots : quelques sources par exécution (limites de Cloudflare).
// Le cron relance un lot chaque minute jusqu'à ce que tout soit à jour.
// Taille du lot réglable avec la variable d'environnement BATCH, 10 par défaut.
const MAX_RUN_MS = 50e3;
// Fréquence de mise à jour automatique choisie dans sources.html (heures ; 0 = jamais). Défaut : chaque jour.
let setCache = null, setPromise = null; /* v381 : réglages Sources relus au plus toutes les 15 s pendant un lot ; v384 : lecture en cours partagée */
export async function getSettings(env) {
  if (setCache && Date.now() - setCache.at < 15000) return setCache.v;
  if (setPromise) return setPromise;
  setPromise = (async () => {
    const v = { updateHours: 24, rtDays: 7, rtBlock: 1, rtSpread: 1, ...JSON.parse((await env.CFG.get('settings')) || '{}') };
    setCache = { at: Date.now(), v }; return v;
  })().finally(() => { setPromise = null; });
  return setPromise;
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
  /* v383 : bouton « Mettre à jour » d'une source = cette source uniquement,
     même si d'autres sont dues selon la fréquence Sources */
  const onlyPend = JSON.parse((await env.CFG.get('only_pending').catch(() => null)) || '[]').filter((id) => byId.has(id));
  const forcePend = new Set(JSON.parse((await env.CFG.get('force_pending').catch(() => null)) || '[]').filter((id) => byId.has(id))); /* v480 : bouton Tout réindexer (forcé) */
  if (onlyPend.length) await env.CFG.put('only_pending', '[]');
  const todo = onlyPend.length ? onlyPend : opt.forceAll ? feeds.map((f) => f.id) : forcePend.size ? [...new Set([...forcePend, ...pending.filter((id) => byId.has(id))])] /* v381 : forçage manuel (workflow, force=oui) : tout, même inchangé */ : [...new Set([...pending.filter((id) => byId.has(id)),
    ...feeds.filter((f) => !st[f.id]).map((f) => f.id),
    ...feeds.filter((f) => st[f.id] && !st[f.id].running && st[f.id].fmt !== INDEX_FMT && !/^erreur/.test(st[f.id].status || '')).map((f) => f.id), // ancien format d'index
    ...feeds.filter((f) => st[f.id] && !st[f.id].running && st[f.id].fmt === INDEX_FMT && st[f.id].search == null && !/^erreur/.test(st[f.id].status || '')).map((f) => f.id), // fichier de recherche des arrêts à créer
    ...feeds.filter((f) => st[f.id]?.running && (st[f.id].beat ? now - +new Date(st[f.id].beat) > 10 * 60e3 : now - +new Date(st[f.id].startedAt) > 60 * 60e3)).map((f) => f.id), // interrompues (plus de nouvelles depuis 10 min)
    ...feeds.filter((f) => MAX_AGE > 0 && st[f.id] && now - +new Date(st[f.id].at) > MAX_AGE).sort((a, b) => +new Date(st[a.id].at) - +new Date(st[b.id].at)).map((f) => f.id)])];
  const lot = todo.slice(0, BATCH), res = [];
  const P = progHub(env); P.phase = 'indexation'; P.startedAt = Date.now(); P.items = {};
  for (const id of lot) P.items[id] = { kind: 'gtfs', country: String(byId.get(id)?.country || '').toUpperCase(), name: byId.get(id)?.name || id, state: 'queued', pct: 0, step: 'En attente', phase: 'attente', queuedAt: Date.now(), updatedAt: Date.now() };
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
      const r = await refreshOne(env, byId.get(id), !!opt.forceAll || forcePend.has(id)); /* v480 : pending seul ne force plus, sinon Tout mettre à jour perdrait le saut inchangé */ res.push(r); done.push(id);
      const err = /^erreur/.test(r.status || '');
      await P.set(id, { state: err ? 'error' : 'done', pct: 100, step: r.status, phase: err ? 'erreur' : 'terminé', endedAt: Date.now(), error: err ? r.status : null, stops: r.stops ?? null, trips: r.trips ?? null }, true); /* v445 */
    }
  };
  await Promise.all([...Array(Math.min(PAR, lot.length || 1))].map(lane));
  const left = JSON.parse((await env.CFG.get('pending')) || '[]').filter((id) => !done.includes(id));
  await env.CFG.put('force_pending', JSON.stringify([...forcePend].filter((id) => !done.includes(id)))); /* v480 */
  await env.CFG.put('lock', '0');
  await env.CFG.put('pending', JSON.stringify(left));
  const prev = JSON.parse((await env.CFG.get('lastRun')) || 'null');
  if (res.some((r) => r.status !== 'inchangé')) await env.CFG.put('pub_pending', '1'); /* v447 : tout inchangé = aucune publication repassée */ /* v335 : publication seulement après une indexation due (fréquence Sources), pas à chaque passage horaire (Chris) */
  P.phase = res.length ? 'publication' : 'terminé'; P._dirty = true; await P.flush(true);
  await env.CFG.put('lastRun', JSON.stringify({ at: new Date().toISOString(), res, remaining: Math.max(0, todo.length - done.length), batch: BATCH, by: opt.by || 'github', prev: prev?.at || null }));
  return res;
}
// Efface peu à peu les index des sources supprimées (limites de Cloudflare)
export async function emptyTrash(env, max = 400) {
  const trash = JSON.parse((await env.CFG.get('trash')) || '[]');
  let ops = 0, ti = 0; /* v384 : curseur au lieu de shift() */
  while (ti < trash.length && ops < max) {
    const l = await env.BUCKET.list({ prefix: `idx/${trash[ti]}/`, limit: 1000 }); ops++;
    if (!l.objects.length) { ti++; continue; }
    await env.BUCKET.delete(l.objects.map((o) => o.key)); ops++;
  }
  await env.CFG.put('trash', JSON.stringify(trash.slice(ti)));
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
  deleted = await deleteKeys(env.BUCKET, batch); /* v384 : lots en parallèle */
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
  await deleteKeys(env.BUCKET, doomed); /* v384 */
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
    else if (u[0] === 0x1f && u[1] === 0x8b) { const { gunzip } = await import('node:zlib'); u = await new Promise((res, rej) => gunzip(u, (e, b) => (e ? rej(e) : res(b)))); } /* v384 : décompression asynchrone, ne bloque plus la boucle */
    else if (enc === 'br') { const { brotliDecompress } = await import('node:zlib'); u = await new Promise((res, rej) => brotliDecompress(u, (e, b) => (e ? rej(e) : res(b)))); }
    return JSON.parse(new TextDecoder().decode(u));
  } catch { return null; }
}
export async function cleanOrphans(env, log = () => {}) {
  const B = env.BUCKET, cfg = await getConfig(env);
  const statics = cfg.filter((f) => f.kind === 'static'), rts = cfg.filter((f) => f.kind === 'rt');
  const keep = new Set(['pub/feeds.json', 'pub/search.json', 'pub/stops.json', 'pub/start.json', 'pub/settings.json', 'pub/usage.json', 'geo/index.json', 'rt/all.pb.gz', 'rt/all.pb.br', 'rt/index.json']); // temps réel groupé (mode GitHub) : jamais balayé
  const keepPrefix = ['cfg/']; /* v437 : pub/country et pub/region ne sont plus gardés en bloc (777 Mo « Autre ») : seuls les groupés attendus ci-dessous sont gardés, les autres sont orphelins */
  for (const f of cfg) keep.add(`gtfs/${f.id}.zip`);
  for (const f of rts) keep.add(`rt/${f.id}.pb`);
  const H = (v) => (v == null ? [] : typeof v === 'string' ? [v] : Array.isArray(v) ? v : Object.values(v));
  const metas = new Map(); /* v384 : meta partagés, lus 12 à la fois (déjà en mémoire après indexation/publication) */
  { let nx = 0; await Promise.all([...Array(Math.min(12, statics.length || 1))].map(async () => { while (nx < statics.length) { const f = statics[nx++]; metas.set(f.id, await getIdxMeta(env, f.id)); } })); }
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
  else {
    const ccs = Object.keys(geoIndex.countries).filter((c) => c !== 'EU'), mans = new Map();
    { let nx = 0; await Promise.all([...Array(Math.min(8, ccs.length || 1))].map(async () => { while (nx < ccs.length) { const cc = ccs[nx++]; mans.set(cc, await readJsonMaybe(B, `geo/${cc}/manifest.json`)); } })); } /* v384 : manifestes en parallèle */
    for (const cc of ccs) {
    const man = mans.get(cc);
    if (!man) { keepPrefix.push(`geo/${cc}/`); continue; }
    keep.add(`geo/${cc}/manifest.json`);
    for (const h of Object.values(man.shards || {})) keep.add(`geo/${cc}/o/${h}.json`);
    if (man.engine?.h) keep.add(`geo/${cc}/o/${man.engine.h}.bin`);
    if ((geoIndex.countries[cc]?.types || []).includes('pfaedle')) for (const f of statics) if (String(f.country || '').toUpperCase() === cc) { keep.add(`geo/${cc}/pfaedle/${f.id}/shapes-index.json.br`); keepPrefix.push(`geo/${cc}/pfaedle/${f.id}/reg/`); } /* v437 : pfaedle décoché = orphelin supprimé, même source GTFS installée */
    for (const r of Object.values(man.engine?.reg || {})) if (r.h) keep.add(`geo/${cc}/o/${r.h}.bin`);
    }
  }
  /* v437 : groupés attendus seulement (même règle que publish.js) + couleurs Europe si cochées */
  if ((geoIndex?.countries?.EU?.types || []).includes('colors')) keep.add('geo/EU/colors.json');
  if (geoIndex?.countries) {
    const ccs = [...new Set([...cfg.map((f) => String(f.country || '').toUpperCase()), ...Object.keys(geoIndex.countries)].filter((c) => /^[A-Z]{2}$/.test(c) && c !== 'EU'))];
    for (const cc of ccs) { keep.add(`pub/country/${cc}.json`);
      const regs = geoIndex.countries[cc]?.regs || [];
      keep.add(`pub/country/${cc}-common.bin`); keep.add(`pub/country/${cc}-regions.bin`); /* v455 */ /* v439 : ancien groupé pays entier = orphelin */
      for (const rk of regs) keep.add(`pub/region/${cc}_${rk}.bin`); }
  } else keepPrefix.push('pub/country/', 'pub/region/', 'geo/EU/'); /* index illisible : rien de supprimé */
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
  await deleteKeys(B, doomed); /* v384 : lots en parallèle */
  if (doomed.length) log(`🧹 Nettoyage R2 : ${doomed.length} fichier(s) orphelin(s) supprimé(s) (${(bytes / 1e6).toFixed(1)} Mo libérés)`);
  return { deleted: doomed.length, bytes };
}

export async function queue(env, ids) {
  const p = JSON.parse((await env.CFG.get('pending')) || '[]');
  await env.CFG.put('pending', JSON.stringify([...new Set([...ids, ...p])]));
}

