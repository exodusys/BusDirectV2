import { handleApi } from './api.js';
import { routed } from './bucket.js';
import { pollRt, rtCached, isPolled } from './rtpoll.js';
import { withAuth } from './auth.js';
import { sweepGtfs, getSettings, purgeJson, withCfg, getConfig, getStatus, setStatus, refreshOne, runBatch, emptyTrash, queue, deleteFeeds } from './refresh.js';

// Cloudflare Worker : stocke les GTFS sélectionnés dans R2 et les met à jour par cron.
// Binding : R2 "BUCKET" (config, GTFS, index). Secret ADMIN_TOKEN facultatif.

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,PUT,POST,PATCH,DELETE,OPTIONS',
  'Access-Control-Allow-Headers': 'Authorization,Content-Type',
};
const json = (d, s = 200, h = {}) =>
  new Response(JSON.stringify(d), { status: s, headers: { ...CORS, 'Content-Type': 'application/json', ...h } });
// Jeton admin : secret ADMIN_TOKEN si défini, sinon le premier jeton envoyé est enregistré
async function authed(req, env) {
  const h = req.headers.get('Authorization') || '';
  if (!h.startsWith('Bearer ') || h.length < 15) return false;
  const tok = h.slice(7);
  if (env.ADMIN_TOKEN) return tok === env.ADMIN_TOKEN;
  const saved = await env.CFG.get('admin_token');
  if (!saved) { await env.CFG.put('admin_token', tok); return true; }
  return saved === tok;
}

// INDEXER = "github" : l'indexation est faite par GitHub Actions (forfait gratuit)
const viaGithub = (env) => String(env.INDEXER || '').toLowerCase() === 'github';
// API GitHub (secret GH_TOKEN, variable GH_REPO)
const gh = (env, path, opt = {}) => fetch(`https://api.github.com/repos/${env.GH_REPO}${path}`, { ...opt,
  headers: { Authorization: 'Bearer ' + env.GH_TOKEN, Accept: 'application/vnd.github+json', 'User-Agent': 'BusDirect', ...(opt.headers || {}) } });
async function indexRuns(env) {
  const out = [];
  for (const status of ['in_progress', 'queued', 'waiting', 'requested', 'pending']) {
    const r = await gh(env, `/actions/runs?status=${status}&per_page=50`);
    if (r.status === 401) throw new Error('GitHub 401 : le secret GH_TOKEN est invalide ou expiré');
    if (r.status === 403 || r.status === 404) throw new Error('GitHub ' + r.status + ' : vérifie GH_REPO (' + env.GH_REPO + ') et la permission « Actions : Read and write » du token');
    if (!r.ok) throw new Error('GitHub ' + r.status);
    for (const x of (await r.json()).workflow_runs || [])
      if (/busdirect-index/.test(x.path || '') || /indexation GTFS/.test(x.name || '')) out.push({ id: x.id, status: x.status, started: x.run_started_at || x.created_at, url: x.html_url, event: x.event, title: x.display_title || x.name || '' });
  }
  // détail des tâches de chaque exécution (indexation des horaires / adresses & lieux) et de l'étape en cours
  await Promise.all(out.slice(0, 8).map(async (run) => {
    try { const r = await gh(env, `/actions/runs/${run.id}/jobs?per_page=20`); if (!r.ok) return;
      run.jobs = ((await r.json()).jobs || []).map((jb) => { const st = (jb.steps || []).find((s) => s.status === 'in_progress');
        return { name: jb.name, status: jb.status, conclusion: jb.conclusion, step: st ? st.name : '', started: jb.started_at }; });
    } catch {} }));
  return out;
}

// Lance le traitement : par le Worker, ou en déclenchant le workflow GitHub (secrets GH_TOKEN + variable GH_REPO)
const kick = (env, ctx) => {
  if (!viaGithub(env)) return ctx.waitUntil(runBatch(env));
  if (env.GH_TOKEN && env.GH_REPO) ctx.waitUntil(fetch(`https://api.github.com/repos/${env.GH_REPO}/dispatches`, {
    method: 'POST', headers: { Authorization: 'Bearer ' + env.GH_TOKEN, Accept: 'application/vnd.github+json', 'User-Agent': 'BusDirect', 'Content-Type': 'application/json' },
    body: JSON.stringify({ event_type: 'busdirect-index' }),
  }).catch(() => {}));
};

// Effacement des index d'une source supprimée : un peu tout de suite, le reste par GitHub Actions
const cleanup = (env, ctx) => {
  ctx.waitUntil(emptyTrash(env, viaGithub(env) ? 6 : 40).catch(() => {}));
  if (viaGithub(env)) kick(env, ctx);
};

// Compartiment public (binding PUB) : index, adresses et temps réel, lus directement par l'app
const withPub = (env) => (env.PUB && !env.__routed ? { ...env, BUCKET: routed(env.BUCKET, env.PUB), __routed: true } : env);

const H = {
  async route(req, env, ctx) {
    if (req.method === 'OPTIONS') return new Response(null, { headers: CORS });
    const url = new URL(req.url);
    const p = url.pathname;

    // Liste publique des sources + attribution (obligatoire en CC BY 4.0)
    if (p === '/feeds' && req.method === 'GET') {
      const [cfg, st, pend, rts] = await Promise.all([getConfig(env), getStatus(env), env.CFG.get('pending'), env.CFG.get('rt_state')]);
      const rtState = JSON.parse(rts || '{}');
      const pending = new Set(JSON.parse(pend || '[]')), sizes = {};
      let cursor;
      do { const l = await env.BUCKET.list({ prefix: 'gtfs/', cursor, limit: 1000 }); l.objects.forEach((o) => (sizes[o.key.slice(5, -4)] = o.size)); cursor = l.truncated ? l.cursor : null; } while (cursor);
      const out = cfg.map((f) => ({
        id: f.id, name: f.name, country: f.country, kind: f.kind,
        license: f.license, attribution: f.attribution, source: f.url,
        needsKey: !!f.needsKey, hasKey: !!((f.auth && f.auth.value) || f.headers), keyOk: f.auth?.ok ?? null, keyAt: f.auth?.at || null,
        authInfo: f.authInfo || '', authType: f.auth?.type || f.authType || '', authName: f.auth?.name || f.authName || '', authPrefix: f.auth?.prefix ?? f.authPrefix ?? '',
        network: f.network, city: f.city, modes: f.modes, uploaded: !!f.uploaded, licenseUrl: f.licenseUrl,
        url: f.kind === 'static' ? `${url.origin}/gtfs/${f.id}.zip` : `${url.origin}/rt/${f.id}`,
        updated: st[f.id]?.updated || null,
        stat: st[f.id] || null, queued: pending.has(f.id),
        size: f.kind === 'static' ? sizes[f.id] || null : null,
        rt: f.kind === 'rt' ? { ...(rtState[f.id] || {}), hash: undefined, poll: f.poll !== false, gap: +f.rtGap || 30 } : undefined,
      }));
      return json({ indexer: viaGithub(env) ? 'github' : 'worker', rtPoll: rtState._ || null, feeds: out, lastRun: JSON.parse((await env.CFG.get('lastRun')) || 'null') });
    }

    // Recherche des arrêts : liste des fichiers, puis chaque fichier lu tel quel depuis R2 (aucun calcul)
    if (p === '/search') {
      const [cfg, st] = await Promise.all([getConfig(env), getStatus(env)]);
      const list = cfg.filter((f) => f.kind === 'static' && st[f.id]?.search).map((f) => ({ id: f.id, c: f.country || '', n: st[f.id].search, at: st[f.id].at }));
      return json(list, 200, { 'Cache-Control': 'public, max-age=300' });
    }
    if (p.startsWith('/search/')) {
      const id = decodeURIComponent(p.slice(8)).replace(/\.json$/, '');
      const obj = await env.BUCKET.get('idx/' + id + '/search.json');
      if (!obj) return json({ error: 'introuvable' }, 404);
      return new Response(obj.body, { headers: { ...CORS, 'Content-Type': 'application/json', 'Cache-Control': 'public, max-age=3600', ETag: obj.httpEtag } });
    }

    // Fichiers d'index et copies GTFS-RT transmis tels quels (le calcul des trajets se fait dans le téléphone)
    if (p.startsWith('/r2/')) {
      const key = decodeURIComponent(p.slice(4));
      if (!/^(idx\/[^/]+\/.+\.json|rt\/[^/]+\.pb|pub\/feeds\.json|geo\/(index|[A-Z]{2}\/manifest|[A-Z]{2}\/colors|[A-Z]{2}\/o\/[0-9a-f]+)\.json|geo\/[A-Z]{2}\/o\/[0-9a-f]+\.bin)$/.test(key) || key.includes('..')) return json({ error: 'interdit' }, 403);
      const versioned = /^(idx\/[^/]+\/(o\/|[a-z0-9]+\/(t|b|c|sh)\/)|geo\/[A-Z]{2}\/o\/)/.test(key);
      const isRT = key.startsWith('rt/');
      const maxAge = versioned ? 604800 : isRT ? 10 : 300;
      // Cache de périphérie : une réponse cachee ne déclenche aucune lecture R2.
      const edge = caches.default;
      const edgeKey = new Request(new URL('/__bd_edge/' + encodeURIComponent(key), url.origin), { method: 'GET' });
      const cached = await edge.match(edgeKey);
      if (cached) return new Response(cached.body, { status: cached.status, headers: cached.headers });
      const B = env.PUB || env.BUCKET;
      const inm = req.headers.get('If-None-Match');
      const obj = await B.get(key, inm ? { onlyIf: { etagDoesNotMatch: inm.replace(/^W\//, '').replace(/"/g, '') } } : undefined);
      if (!obj) return json({ error: 'introuvable' }, 404);
      if (!('body' in obj) || !obj.body) return new Response(null, { status: 304, headers: { ...CORS, ETag: obj.httpEtag } });
      const br = obj.httpMetadata?.contentEncoding === 'br';
      const response = new Response(obj.body, { ...(br ? { encodeBody: 'manual' } : {}), headers: { ...CORS, ...(br ? { 'Content-Encoding': 'br' } : {}), 'Access-Control-Expose-Headers': 'X-At, ETag',
        'Content-Type': key.endsWith('.pb') ? 'application/x-protobuf' : key.endsWith('.bin') ? 'application/octet-stream' : 'application/json', ETag: obj.httpEtag,
        'Cache-Control': 'public, max-age=' + maxAge + (versioned ? ', immutable' : ''), 'X-At': obj.customMetadata?.at || '' } });
      ctx.waitUntil(edge.put(edgeKey, response.clone()));
      return response;
    }

    // Moteurs publiés (page Déploiement) : horaires (une source installée = un moteur) et adresses & lieux (un pays = un moteur)
    if (p === '/engines' && req.method === 'GET') {
      const out = [], feeds = (await getConfig(env)).filter((f) => f.kind === 'static');
      await Promise.all(feeds.map(async (f) => { const o = await env.BUCKET.get(`idx/${f.id}/meta.json`).catch(() => null); if (!o) return; const m = await o.json().catch(() => null); if (!m || !m.rt) return;
        const days = Object.keys(m.rt).map(Number).sort(), last = m.rtHist && m.rtHist.at(-1);
        const hs = [...new Set(Object.values(m.rt).flatMap((v) => (typeof v === 'string' ? [v] : Object.values(v || {}))))], b = (await Promise.all(hs.map((h) => env.BUCKET.head(`idx/${f.id}/o/${h}.json`).then((x) => x?.size || 0).catch(() => 0)))).reduce((a, x) => a + x, 0);
        out.push({ kind: 'gtfs', id: f.id, name: f.name || f.id, at: m.rtAt || m.built, how: last?.how, d0: days[0], d1: days.at(-1), b: b || last?.b, deploys: (m.rtHist || []).length || 1, hist: m.rtHist || [], prev: Object.keys(m.rtPrev || {}).length > 0 }); }));
      const ixo = await env.BUCKET.get('geo/index.json').catch(() => null), ix = ixo ? await gunzipJson(ixo).catch(() => ({})) : {};
      await Promise.all(Object.keys(ix.countries || {}).map(async (cc) => { const o = await env.BUCKET.get(`geo/${cc}/manifest.json`).catch(() => null); if (!o) return; const m = await gunzipJson(o).catch(() => null); if (!m || !m.engine) return;
        out.push({ kind: 'geo', id: cc, name: cc, at: m.engine.at || m.at, how: m.engine.how, b: m.engine.b, n: m.engine.n, deploys: (m.engine.hist || []).length || 1, hist: m.engine.hist || [] }); }));
      out.sort((a, b) => (a.kind > b.kind) - (a.kind < b.kind) || String(a.name).localeCompare(String(b.name)));
      return json({ engines: out }, 200, { 'Cache-Control': 'no-store' });
    }
    // Base d'adresses, lieux et POI (préparée par GitHub Actions)
    if (p === '/geo' && req.method === 'GET') {
      const [c, st, ix] = await Promise.all([env.CFG.get('geo'), env.CFG.get('geo_status'), env.BUCKET.get('geo/index.json')]);
      const cfg = JSON.parse(c || '{}'), feedCC = [...new Set((await getConfig(env)).map((f) => String(f.country || '').toUpperCase()).filter(Boolean))];
      return json({ europeColors: !!cfg.europeColors, auto: cfg.auto ?? 7, countries: cfg.countries || null, types: cfg.types || {}, feedCountries: feedCC, status: JSON.parse(st || 'null'), index: ix ? await gunzipJson(ix) : { countries: {} } }, 200, { 'Cache-Control': 'no-store' });
    }
    if (p === '/geo' && req.method === 'PUT') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const b = await req.json().catch(() => ({}));
      const prevCfg = JSON.parse((await env.CFG.get('geo')) || '{}');
      if (b.europeColors != null && !b.countries) { await env.CFG.put('geo', JSON.stringify({ ...prevCfg, europeColors: !!b.europeColors })); return json({ ok: true, europeColors: !!b.europeColors }); } // section Europe : couleurs des lignes
      if (b.auto != null && !b.countries) { const a = +b.auto; if (![0, 7, 30, 90].includes(a)) return json({ error: 'fréquence invalide' }, 400); await env.CFG.put('geo', JSON.stringify({ ...prevCfg, auto: a })); return json({ ok: true, auto: a }); } // mise à jour auto / manuelle
      const countries = [...new Set((b.countries || []).map((c) => String(c).toUpperCase()).filter((c) => /^[A-Z]{2}$/.test(c)))];
      const types = {}; for (const [c, t] of Object.entries(b.types || {})) if (/^[A-Z]{2}$/.test(c)) types[c] = (t || []).filter((x) => ['places', 'addr', 'poi', 'stops', 'colors', 'shapes', 'walk', 'near'].includes(x));
      await env.CFG.put('geo', JSON.stringify({ ...prevCfg, countries, types }));
      return json({ ok: true, countries, types });
    }
    if (p === '/geo/run' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      if (!env.GH_TOKEN || !env.GH_REPO) return json({ error: 'secret GH_TOKEN ou variable GH_REPO manquant' }, 400);
      const body = await req.json().catch(() => ({}));
      // validation : pas de 2e lancement tant qu'une préparation tourne ou vient d'être demandée (GitHub démarre en ~1 min)
      { const st = JSON.parse((await env.CFG.get('geo_status')) || 'null'), ln = JSON.parse((await env.CFG.get('geo_launch')) || 'null'), now = Date.now();
        const alive = st && st.running && now - Date.parse(st.beat || 0) < 15 * 60e3;
        const pending = ln && now - ln.at < 10 * 60e3 && !(st && Date.parse(st.beat || 0) > ln.at);
        if ((alive || pending) && !body.force) {
          const who = alive ? (st.current || (st.list || []).join(', ') || 'un pays') : ((ln.only || []).join(', ') || 'tous les pays cochés');
          return json({ error: `préparation déjà ${alive ? 'en cours' : 'demandée'} (${who}) : attends qu’elle se termine ou arrête-la`, busy: true }, 409); } }
      await env.CFG.put('geo_launch', JSON.stringify({ at: Date.now(), only: Array.isArray(body.only) ? body.only.map((x) => String(x).toUpperCase()) : null }));
      await env.CFG.put('geo_stop', 'false');
      await env.CFG.put('geo_job', JSON.stringify(Array.isArray(body.only) ? { only: body.only.map((x) => String(x).toUpperCase()) } : {}));
      const r = await fetch(`https://api.github.com/repos/${env.GH_REPO}/dispatches`, { method: 'POST',
        headers: { Authorization: 'Bearer ' + env.GH_TOKEN, Accept: 'application/vnd.github+json', 'User-Agent': 'BusDirect', 'Content-Type': 'application/json' },
        body: JSON.stringify({ event_type: 'busdirect-geo' }) });
      return json({ ok: r.ok, status: r.status }, r.ok ? 200 : 502);
    }
    if (p === '/geo/stop' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      await env.CFG.put('geo_stop', 'true'); await env.CFG.delete('geo_launch').catch(() => {}); return json({ ok: true });
    }
    // Configuration publique des sources (sans clés API)
    if (p === '/pubcfg') {
      const cfg = (await getConfig(env)).map(({ auth, headers, ...f }) => f);
      return json(cfg, 200, { 'Cache-Control': 'public, max-age=60', 'X-Public-Base': env.PUBLIC_URL || '', 'Access-Control-Expose-Headers': 'X-Public-Base' });
    }

    // GTFS statique depuis R2
    if (p.startsWith('/gtfs/')) {
      const obj = await env.BUCKET.get(p.slice(1));
      if (!obj) return json({ error: 'introuvable' }, 404);
      return new Response(obj.body, {
        headers: { ...CORS, 'Content-Type': 'application/zip', 'Cache-Control': 'public, max-age=3600', ETag: obj.httpEtag },
      });
    }

    // GTFS-RT : cache de lecture de l'index à 10 s. La fréquence de récupération
    // des flux fournisseurs reste pilotée par « Intervalle pour toutes les sources temps réel ».
    if (p.startsWith('/rt/')) {
      const id = p.slice(4).replace(/\.pb$/, '');
      const edge = caches.default;
      const edgeHit = await edge.match(req);
      if (edgeHit) return edgeHit;
      const cacheResponse = (response) => {
        ctx.waitUntil(edge.put(req, response.clone()));
        return response;
      };
      const c = await rtCached(env, id);
      if (c) return cacheResponse(new Response(c.obj.body, { headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'Cache-Control': 'public, max-age=10', 'X-BusDirect-Age': String(Math.round((Date.now() - c.at) / 1000)) } }));
      const cfgAll = await getConfig(env), f = cfgAll.find((x) => x.id === id && x.kind === 'rt');
      if (!f) return json({ error: 'introuvable' }, 404);
      if (await isPolled(env, cfgAll, id)) {
        // Source suivie par le cron : ne jamais contourner l'intervalle choisi dans Sources.
        const old = await rtCached(env, id, 30 * 60e3);
        if (old) return cacheResponse(new Response(old.obj.body, { headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'Cache-Control': 'public, max-age=10', 'X-BusDirect-Age': String(Math.round((Date.now() - old.at) / 1000)) } }));
        return json({ error: 'flux pas encore copié par le cron (patiente une minute)' }, 503);
      }
      // Secours pour les flux non suivis par le cron : cache Edge de 10 s.
      const [ru, rh] = withAuth(f);
      const up = await fetch(ru, { headers: rh });
      return cacheResponse(new Response(up.body, { status: up.status, headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'Cache-Control': 'public, max-age=10', 'X-BusDirect-Age': 'direct' } }));
    }

    // Espace utilisé dans R2 (total, par type, par source)
    // Supprimer tout de suite les anciens fichiers moteur (étalement + orphelins) de toutes les sources
    if (p === '/storage/clean' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const B = env.BUCKET, H = (v) => (v == null ? [] : typeof v === 'string' ? [v] : Object.values(v)), F = (h) => String(h).split('@')[0].replace(/~.*$/, '');
      let n = 0, bytes = 0;
      for (const f of (await getConfig(env)).filter((x) => x.kind === 'static')) {
        const mo = await B.get(`idx/${f.id}/meta.json`).catch(() => null); if (!mo) continue; const m = await mo.json().catch(() => null); if (!m) continue;
        const cur = new Set([...Object.values(m.rt || {}).flatMap(H), ...(m.rtBase ? [m.rtBase] : [])].map(F)), del = [];
        let cursor; do { const l = await B.list({ prefix: `idx/${f.id}/o/`, cursor, limit: 1000 }); for (const o of l.objects) { const h = F(o.key.slice(`idx/${f.id}/o/`.length).replace(/\.json$/, '')); if (!cur.has(h)) { del.push(o.key); bytes += o.size; } } cursor = l.truncated ? l.cursor : null; } while (cursor);
        if (m.rtPrev && Object.keys(m.rtPrev).length || (m.rtPacks && Object.keys(m.rtPacks).some((k) => !cur.has(k)))) { m.rtPrev = {}; if (m.rtPacks) for (const k of Object.keys(m.rtPacks)) if (!cur.has(k)) delete m.rtPacks[k];
          await B.put(`idx/${f.id}/meta.json`, JSON.stringify(m), { httpMetadata: { contentType: 'application/json', cacheControl: 'no-cache' } }); } // meta d'abord (plus aucun téléphone ne vise les anciens)…
        for (let i = 0; i < del.length; i += 1000) await B.delete(del.slice(i, i + 1000)); n += del.length; } // …puis suppression
      try { await B.delete('cfg/storage_cache'); } catch {}
      return json({ ok: true, deleted: n, bytes });
    }
    if (p === '/storage') {
      // Résultat mis en cache 15 min (lister des dizaines de milliers de tuiles dépasse les limites gratuites)
      let c = null;
      try { const cached = await env.BUCKET.get('cfg/storage_cache'); c = cached ? await cached.json() : null; } catch (e) {}
      // Mesure exacte publiée par GitHub Actions pendant l'indexation (toutes les 10 s)
      if (c && c.live && Date.now() - c.at < 2 * 60e3) return json(c, 200, { 'Cache-Control': 'no-store' });
      if (c && !c.live && !url.searchParams.has('fresh') && Date.now() - c.at < 15 * 60e3) return json(c, 200, { 'Cache-Control': 'no-store' });
      try {
      const by = { gtfs: 0, index: 0, geo: 0, rt: 0, config: 0, autre: 0 }, per = {}, perN = {}, oF = {}; // oF : fichiers moteur idx/<id>/o/<n°>.json (taille) pour le détail nouveaux / anciens
      let total = 0, count = 0, cursor, calls = 0, partial = false;
      do {
        let l;
        for (let a = 0; ; a++) { try { l = await env.BUCKET.list({ cursor, limit: 1000 }); break; } catch (e) { if (a >= 2) throw e; await new Promise((r) => setTimeout(r, 400 * (a + 1))); } }
        calls++;
        for (const o of l.objects) {
          total += o.size; count++;
          const k = o.key, id = k.startsWith('gtfs/') ? k.slice(5).replace(/\.zip$/, '') : k.startsWith('idx/') ? k.split('/')[1] : null;
          by[k.startsWith('gtfs/') ? 'gtfs' : k.startsWith('idx/') ? 'index' : k.startsWith('geo/') ? 'geo' : k.startsWith('rt/') ? 'rt' : k.startsWith('cfg/') ? 'config' : 'autre'] += o.size;
          if (id) per[id] = (per[id] || 0) + o.size;
          if (k.startsWith('idx/')) { perN[id] = (perN[id] || 0) + 1; const m = /^idx\/[^/]+\/o\/([^/]+)\.json$/.exec(k); if (m) (oF[id] ||= []).push([m[1].replace(/[~@].*$/, ''), o.size]); }
        }
        cursor = l.truncated ? l.cursor : null;
        if (cursor && calls >= 40) { partial = true; break; }
      } while (cursor);
      const FREE = 10 * 1e9; // offre gratuite R2 : 10 Go
      // détail par horaire : fichiers du moteur actuel, anciens gardés pendant l'étalement, anciens orphelins, autres fichiers d'index
      const split = {};
      await Promise.all(Object.keys(per).map(async (id) => { if (!oF[id]) return; let m = null; try { const mo = await env.BUCKET.get(`idx/${id}/meta.json`); m = mo ? await mo.json() : null; } catch {}
        const H = (v) => (v == null ? [] : typeof v === 'string' ? [v] : Object.values(v)), cur = new Set([...(m ? Object.values(m.rt || {}).flatMap(H) : []), ...(m && m.rtBase ? [m.rtBase] : [])].map((x) => String(x).replace(/[~@].*$/, ''))), prv = new Set((m ? Object.values(m.rtPrev || {}).flatMap(H) : []).map((x) => String(x).replace(/[~@].*$/, '')));
        const d = { cur: 0, curN: 0, prev: 0, prevN: 0, old: 0, oldN: 0, other: 0 }; let oT = 0;
        for (const [h, sz] of oF[id]) { oT += sz; if (cur.has(h)) { d.cur += sz; d.curN++; } else if (prv.has(h)) { d.prev += sz; d.prevN++; } else { d.old += sz; d.oldN++; } }
        d.other = Math.max(0, per[id] - oT); split[id] = d; }));
      const out = { total, count, by, per, perN, split, partial, free: FREE, available: Math.max(0, FREE - total), at: Date.now() };
      await env.BUCKET.put('cfg/storage_cache', JSON.stringify(out)).catch(() => {});
      return json(out, 200, { 'Cache-Control': 'no-store' });
      } catch (e) {
        // R2 surchargé (indexation en cours) : on renvoie la dernière mesure connue
        if (c) return json({ ...c, stale: true }, 200, { 'Cache-Control': 'no-store' });
        return json({ busy: true, error: 'R2 occupé par l’indexation, réessaie plus tard' }, 200, { 'Cache-Control': 'no-store' });
      }
    }

    // Suppression de tous les fichiers .json de R2 (index), par paquets pour rester dans les limites
    // Réglages (fréquence de mise à jour automatique)
    // Adresse publique du compartiment (lecture directe par l'app, sans passer par le Worker)
    if (p === '/public') return json({ base: env.PUBLIC_URL || '' }, 200, { 'Cache-Control': 'public, max-age=300' });
    // Consommation Cloudflare (requêtes Worker du jour et du mois, taille R2, opérations classe A / B du mois)
    // via l'API GraphQL Analytics de Cloudflare : identifiant de compte + jeton « Account Analytics : Read » gardés dans le compartiment privé
    if (p === '/usage/cfg' && req.method === 'PUT') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const b = await req.json().catch(() => ({}));
      const cur = JSON.parse((await env.CFG.get('cf_usage')) || '{}');
      if (b.account != null) cur.account = String(b.account).trim();
      if (b.token) cur.token = String(b.token).trim();
      await env.CFG.put('cf_usage', JSON.stringify(cur)); await env.CFG.put('usage_cache', '');
      return json({ ok: true, account: cur.account, hasToken: !!cur.token });
    }
    if (p === '/usage' && req.method === 'GET') { // lecture libre (chiffres de consommation seulement, jamais les identifiants)
      const cfg = JSON.parse((await env.CFG.get('cf_usage')) || '{}');
      if (!cfg.account || !cfg.token) return json({ needCfg: true, account: cfg.account || '', hasToken: !!cfg.token });
      const fresh = url.searchParams.get('fresh') === '1', cached = JSON.parse((await env.CFG.get('usage_cache')) || 'null');
      if (!fresh && cached && Date.now() - cached.at < 5 * 60e3) return json(cached, 200, { 'Cache-Control': 'no-store' });
      const now = new Date(), d0 = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
      const m0 = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1)), st0 = new Date(now - 2 * 86400e3);
      const query = `query($a:String!,$d0:Time!,$m0:Time!,$t1:Time!,$s0:Time!){viewer{accounts(filter:{accountTag:$a}){
        wd:workersInvocationsAdaptive(limit:1000,filter:{datetime_geq:$d0,datetime_leq:$t1}){sum{requests}dimensions{scriptName}}
        wm:workersInvocationsAdaptive(limit:1000,filter:{datetime_geq:$m0,datetime_leq:$t1}){sum{requests}dimensions{scriptName}}
        ops:r2OperationsAdaptiveGroups(limit:10000,filter:{datetime_geq:$m0,datetime_leq:$t1}){sum{requests}dimensions{actionType bucketName}}
        st:r2StorageAdaptiveGroups(limit:1000,filter:{datetime_geq:$s0,datetime_leq:$t1},orderBy:[datetime_DESC]){max{payloadSize metadataSize objectCount}dimensions{bucketName datetime}}}}}`;
      let j;
      try {
        const r = await fetch('https://api.cloudflare.com/client/v4/graphql', { method: 'POST', headers: { Authorization: 'Bearer ' + cfg.token, 'Content-Type': 'application/json' },
          body: JSON.stringify({ query, variables: { a: cfg.account, d0: d0.toISOString(), m0: m0.toISOString(), t1: now.toISOString(), s0: st0.toISOString() } }) });
        j = await r.json();
      } catch (e) { return json({ error: 'API Cloudflare injoignable : ' + e.message }, 502); }
      if (j.errors?.length) return json({ error: j.errors.map((e) => e.message).join(' · ') }, 502);
      const A = j.data?.viewer?.accounts?.[0] || {};
      const sum = (l) => (l || []).reduce((s, x) => s + (x.sum?.requests || 0), 0);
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
      const out = { at: Date.now(), day: { from: d0.toISOString(), to: now.toISOString(), requests: sum(A.wd) },
        month: { from: m0.toISOString(), to: now.toISOString(), requests: sum(A.wm), classA: ca, classB: cb },
        r2: { size, objects }, buckets,
        limits: { requestsDay: 100000, classA: 1e6, classB: 1e7, size: 10e9 } };
      await env.CFG.put('usage_cache', JSON.stringify(out));
      return json(out, 200, { 'Cache-Control': 'no-store' });
    }
    if (p === '/settings') {
      if (req.method === 'GET') return json(await getSettings(env), 200, { 'Cache-Control': 'no-store' });
      if (req.method === 'PUT') {
        if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
        const b = await req.json().catch(() => ({})), cur = await getSettings(env), was = (cur.rtDays ?? 7) + ':' + (cur.rtBlock || 1);
        if (b.updateHours != null) { const h = +b.updateHours; if (!(h >= 0 && h <= 24 * 90)) return json({ error: 'fréquence invalide' }, 400); cur.updateHours = h; }
        if (b.rtSpread != null) { const x = +b.rtSpread; if (!(x >= 1 && x <= 14)) return json({ error: 'étalement invalide' }, 400); cur.rtSpread = Math.round(x); }
        if (b.rtBlock != null) { const x = +b.rtBlock; if (!(x >= 1 && x <= 402)) return json({ error: 'fréquence du moteur invalide' }, 400); cur.rtBlock = Math.round(x); }
        if (b.rtDays != null) { const x = +b.rtDays; if (!(x === 0 || (x >= 1 && x <= 400))) return json({ error: 'nombre de jours invalide' }, 400); cur.rtDays = Math.round(x); }
        let rtSet = 0; // intervalle général des GTFS-RT : appliqué à toutes les sources temps réel installées
        if (b.rtGapAll != null) { const g = Math.round(+b.rtGapAll); if (!(g >= 10 && g <= 86400)) return json({ error: 'rafraîchissement entre 10 s et 24 h' }, 400); cur.rtGapAll = g;
          const cfg = await getConfig(env); for (const f of cfg) if (f.kind === 'rt') { f.rtGap = g; rtSet++; } await env.CFG.put('feeds', JSON.stringify(cfg)); }
        await env.CFG.put('settings', JSON.stringify(cur));
        // moteur rapide modifié : toutes les sources sont refaites tout de suite (sans attendre la prochaine vérification)
        let requeued = 0;
        if ((cur.rtDays ?? 7) + ':' + (cur.rtBlock || 1) !== was) { const ids = (await getConfig(env)).filter((f) => f.kind === 'static').map((f) => f.id); if (ids.length) { await queue(env, ids); requeued = ids.length; try { kick(env, ctx); } catch {} } }
        return json({ ok: true, requeued, rtSet, ...cur });
      }
    }
    if (p === '/storage/purge-json' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      if (viaGithub(env)) {
        // Des dizaines de milliers de fichiers : trop pour le Worker gratuit, GitHub Actions s'en charge
        const gz = await sweepGtfs(env).catch(() => 0); // les .zip des sources supprimées partent tout de suite
        await env.CFG.put('purge', String(Date.now())); kick(env, ctx);
        return json({ ok: true, deleted: 0, done: true, github: true, message: 'Suppression confiée à GitHub Actions (quelques minutes).' });
      }
      let deleted = 0, after = url.searchParams.get('cursor') || undefined, ops = 0, more = false;
      do {
        const l = await env.BUCKET.list({ startAfter: after, limit: 1000 }); ops++;
        const all = l.objects.map((o) => o.key), keys = all.filter((k) => k.endsWith('.json'));
        if (keys.length) { await env.BUCKET.delete(keys); ops++; deleted += keys.length; }
        more = l.truncated && all.length > 0; if (all.length) after = all[all.length - 1];
      } while (more && ops < 30);
      if (!more) await purgeJson(env);
      return json({ ok: true, deleted, done: !more, cursor: more ? after : null });
    }

    // Import manuel d'un fichier GTFS (.zip) envoyé depuis sources.html
    if (p.startsWith('/upload/') && req.method === 'PUT') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const id = decodeURIComponent(p.slice(8)).replace(/[^\w-]/g, '_').slice(0, 90);
      const len = +req.headers.get('Content-Length') || 0;
      if (!len) return json({ error: 'fichier vide ou taille inconnue' }, 400);
      if (len > 100e6) return json({ error: 'fichier trop gros (max. 100 Mo via le Worker)' }, 413);
      const q = url.searchParams;
      await env.BUCKET.put('gtfs/' + id + '.zip', req.body, { httpMetadata: { contentType: 'application/zip' } });
      // Vérifie que c'est bien un zip (signature « PK »)
      const head = await env.BUCKET.get('gtfs/' + id + '.zip', { range: { offset: 0, length: 4 } });
      const sig = new Uint8Array(await head.arrayBuffer());
      if (sig[0] !== 0x50 || sig[1] !== 0x4b) { await env.BUCKET.delete(['gtfs/' + id + '.zip']); return json({ error: 'ce fichier n’est pas un zip' }, 400); }
      const feed = { id, kind: 'static', uploaded: true, url: 'r2://gtfs/' + id + '.zip', name: q.get('name') || id, country: (q.get('country') || '').toUpperCase(),
        city: q.get('city') || '', network: q.get('network') || '', license: q.get('license') || '', attribution: q.get('attribution') || q.get('network') || q.get('name') || '' };
      const cfg = (await getConfig(env)).filter((f) => f.id !== id); cfg.push(feed);
      await env.CFG.put('feeds', JSON.stringify(cfg));
      await env.CFG.put('meta:' + id, JSON.stringify({ updated: new Date().toISOString() }));
      await setStatus(env, id, null); await queue(env, [id]); kick(env, ctx);
      return json({ ok: true, id, size: len });
    }

    // Workflow GitHub : état en cours
    if (p === '/github' && req.method === 'GET') {
      if (!env.GH_TOKEN || !env.GH_REPO) return json({ configured: false, runs: [] });
      try { return json({ configured: true, runs: await indexRuns(env), stop: +((await env.CFG.get('stop')) || 0) || null }); }
      catch (e) { return json({ configured: true, runs: [], error: e.message }); }
    }
    // Workflow GitHub : arrêt
    if (p === '/github/stop' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      await env.CFG.put('stop', String(Date.now())); // le script s'arrête avant la source suivante
      let cancelled = 0, error = null;
      if (env.GH_TOKEN && env.GH_REPO) {
        try {
          const runs = await indexRuns(env);
          for (const run of runs) {
            let r = await gh(env, `/actions/runs/${run.id}/cancel`, { method: 'POST' });
            // Si l'annulation normale est refusée, annulation forcée
            if (!(r.ok || r.status === 202)) r = await gh(env, `/actions/runs/${run.id}/force-cancel`, { method: 'POST' });
            if (r.ok || r.status === 202) cancelled++;
            else error = 'GitHub ' + r.status + (r.status === 403 ? ' : le token n’a pas la permission « Actions : Read and write »' : r.status === 409 ? ' : exécution déjà terminée' : '');
          }
          if (!runs.length) error = 'aucune exécution GitHub en cours';
        } catch (e) { error = e.message; }
      } else error = 'secret GH_TOKEN ou variable GH_REPO absents : seul le signal d’arrêt a été envoyé';
      // Les sources en cours de traitement repassent en attente
      const st = await getStatus(env), pend = JSON.parse((await env.CFG.get('pending')) || '[]');
      for (const [id, s] of Object.entries(st)) if (s.running) { delete st[id]; pend.unshift(id); }
      await env.CFG.put('status', JSON.stringify(st)); await env.CFG.put('pending', JSON.stringify([...new Set(pend)]));
      await env.CFG.put('lock', '0');
      return json({ ok: true, cancelled, error });
    }

    // Taille d'un fichier distant (HEAD, sinon requête d'un seul octet)
    // shapes.txt présent ? Lit seulement la fin du zip (répertoire central) par requêtes Range, sans télécharger le fichier
    if (p === '/zipls') { // + taille du fichier GTFS zip
      const t = url.searchParams.get('url') || '';
      if (!/^https?:\/\//.test(t)) return json({ error: 'url' }, 400);
      const H = { 'User-Agent': 'BusDirect' }, cc = { 'Cache-Control': 'public, max-age=604800' };
      try {
        let r = await fetch(t, { redirect: 'follow', headers: { ...H, Range: 'bytes=-66000' } });
        if (r.status !== 206) { try { await r.body?.cancel(); } catch {} return json({ shapes: null, why: 'range', total: +r.headers.get('Content-Length') || null }, 200, cc); }
        const total = +(r.headers.get('Content-Range') || '').split('/')[1] || 0; let tail = new Uint8Array(await r.arrayBuffer());
        let e = -1; for (let i = tail.length - 22; i >= 0; i--) if (tail[i] === 0x50 && tail[i + 1] === 0x4b && tail[i + 2] === 5 && tail[i + 3] === 6) { e = i; break; }
        if (e < 0) return json({ shapes: null, why: 'zip' }, 200, cc);
        const dv = new DataView(tail.buffer, tail.byteOffset); let cdSize = dv.getUint32(e + 12, true), cdOff = dv.getUint32(e + 16, true);
        const tailStart = total - tail.length; let cd;
        if (cdOff === 0xffffffff || cdSize === 0xffffffff) return json({ shapes: null, why: 'zip64' }, 200, cc);
        if (cdOff >= tailStart) cd = tail.subarray(cdOff - tailStart, cdOff - tailStart + cdSize);
        else { if (cdSize > 4e6) return json({ shapes: null, why: 'cd' }, 200, cc);
          const r2 = await fetch(t, { redirect: 'follow', headers: { ...H, Range: `bytes=${cdOff}-${cdOff + cdSize - 1}` } }); cd = new Uint8Array(await r2.arrayBuffer()); }
        const v = new DataView(cd.buffer, cd.byteOffset, cd.byteLength), names = [], td = new TextDecoder(); let shSize = null, shZip = null;
        for (let o = 0; o + 46 <= cd.length && v.getUint32(o, true) === 0x02014b50;) { const n = v.getUint16(o + 28, true), x = v.getUint16(o + 30, true), c = v.getUint16(o + 32, true);
          const nm = td.decode(cd.subarray(o + 46, o + 46 + n)).split('/').pop().toLowerCase(); names.push(nm);
          if (nm === 'shapes.txt') { shZip = v.getUint32(o + 20, true); shSize = v.getUint32(o + 24, true); } o += 46 + n + x + c; }
        return json({ shapes: names.includes('shapes.txt'), total, files: names.length }, 200, cc);
      } catch (err) { return json({ shapes: null, why: err.message }); }
    }
    if (p === '/size') {
      const t = url.searchParams.get('url') || '';
      if (!/^https?:\/\//.test(t)) return json({ error: 'url' }, 400);
      try {
        let r = await fetch(t, { method: 'HEAD', redirect: 'follow', headers: { 'User-Agent': 'BusDirect' } });
        let size = +r.headers.get('Content-Length') || null;
        if (!size || !r.ok) {
          r = await fetch(t, { redirect: 'follow', headers: { 'User-Agent': 'BusDirect', Range: 'bytes=0-0' } });
          const cr = r.headers.get('Content-Range');
          size = cr ? +cr.split('/')[1] || null : (r.status === 200 ? +r.headers.get('Content-Length') || null : null);
          try { await r.body?.cancel(); } catch {}
        }
        return json({ size, status: r.status }, 200, { 'Cache-Control': 'public, max-age=86400' });
      } catch (e) { return json({ size: null, error: e.message }); }
    }

    // Catalogues de sources (évite les blocages CORS du navigateur), hôtes autorisés uniquement
    if (p === '/catalog') {
      const t = url.searchParams.get('u') || '';
      let h; try { h = new URL(t).hostname; } catch { return json({ error: 'url' }, 400); }
      if (!['storage.googleapis.com', 'transit.land', 'api.github.com', 'raw.githubusercontent.com', 'gtfs.zone', 'files.mobilitydatabase.org', 'opendata.swiss', 'transport.data.gouv.fr', 'data.public-transport.earth', 'data.europa.eu'].some((x) => h === x || h.endsWith('.' + x))) return json({ error: 'hôte refusé' }, 403);
      const up = await fetch(t, { headers: { 'User-Agent': 'BusDirect' }, cf: { cacheTtl: 3600, cacheEverything: true } });
      return new Response(up.body, { status: up.status, headers: { ...CORS, 'Content-Type': up.headers.get('Content-Type') || 'text/plain' } });
    }

    // Proxy de téléchargement (contourne le CORS), limité aux URL configurées ou admin
    if (p === '/proxy') {
      const target = url.searchParams.get('url');
      const known = (await getConfig(env)).some((f) => f.url === target);
      if (!target || (!known && !(await authed(req, env)) && !/^https:\/\//.test(target))) return json({ error: 'url' }, 400);
      const kf = (await getConfig(env)).find((f) => f.url === target);
      const [pu, ph] = kf ? withAuth(kf) : [target, { 'User-Agent': 'BusDirect' }];
      const up = await fetch(pu, { headers: ph });
      const name = (url.searchParams.get('name') || 'gtfs').replace(/[^\w-]/g, '');
      return new Response(up.body, {
        status: up.status,
        headers: { ...CORS, 'Content-Type': 'application/zip', 'Content-Disposition': `attachment; filename="${name}.zip"` },
      });
    }

    // API horaires / itinéraires calculée depuis les GTFS de R2 (aucun service externe)
    if (p.startsWith('/api/')) {
      try { return await handleApi(env, p, url.searchParams); }
      catch (e) { return json({ error: e.message }, 500); }
    }

    // Admin
    if (p === '/config' && req.method === 'PUT') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const feeds = await req.json();
      if (!Array.isArray(feeds)) return json({ error: 'tableau attendu' }, 400);
      await env.CFG.put('feeds', JSON.stringify(feeds));
      return json({ ok: true, count: feeds.length });
    }
    // Test d'une adresse (autre année d'un horaire) et recherche d'une version plus récente d'un fichier daté
    if (p === '/probe' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const b = await req.json().catch(() => ({}));
      const test = async (u) => { try { const r = await fetch(u, { headers: { Range: 'bytes=0-3', 'User-Agent': 'BusDirect/1.0' }, redirect: 'follow' });
          const ok = r.ok || r.status === 206; let zip = false; if (ok) { const x = new Uint8Array(await r.arrayBuffer()).slice(0, 4); zip = x[0] === 0x50 && x[1] === 0x4b; } else r.body?.cancel?.();
          return { url: u, ok: ok && (zip || /zip|octet/.test(r.headers.get('content-type') || '')), status: r.status, zip, finalUrl: r.url }; } catch (e) { return { url: u, ok: false, error: e.message }; } };
      if (Array.isArray(b.urls)) return json({ results: await Promise.all(b.urls.slice(0, 6).map(test)) });
      // b.dated : adresse avec une date (2026-12-08, 20261208, 2026_12_08) → liens plus récents trouvés dans la page du dossier/jeu de données
      if (b.dated) {
        const u = String(b.dated), DRX = /(20\d\d)([-_]?)(0[1-9]|1[0-2])\2(0[1-9]|[12]\d|3[01])/;
        const m = DRX.exec(u); if (!m) return json({ error: 'pas de date dans l’adresse' }, 400);
        const cur = +(m[1] + m[3] + m[4]), file = u.split('?')[0].split('/').pop(), [pre, post] = [file.slice(0, file.indexOf(m[0]) >= 0 ? file.indexOf(m[0]) : 0), file.includes(m[0]) ? file.slice(file.indexOf(m[0]) + m[0].length) : ''];
        const esc = (t) => t.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
        const pages = [...new Set([u.slice(0, u.lastIndexOf('/') + 1), ...(b.pages || [])].filter((x) => /^https?:\/\//.test(x)))].slice(0, 4);
        const found = new Map();
        for (const pg of pages) { try { const r = await fetch(pg, { headers: { 'User-Agent': 'BusDirect/1.0', Accept: 'text/html,*/*' }, redirect: 'follow' }); if (!r.ok) continue;
          const html = (await r.text()).slice(0, 3e6);
          const rx = file.includes(m[0]) ? new RegExp(esc(pre) + '(20\\d\\d)([-_]?)(\\d\\d)\\2(\\d\\d)' + esc(post).replace(/\d/g, '\\d'), 'g') : new RegExp('[^"\'\\s<>]*(20\\d\\d)([-_]?)(\\d\\d)\\2(\\d\\d)[^"\'\\s<>]*\\.zip', 'g');
          for (const hm of html.matchAll(/href\s*=\s*["']([^"']+)["']/gi)) { const h = hm[1].replace(/&amp;/g, '&'); rx.lastIndex = 0; const mm = rx.exec(h.split('/').pop() || h); if (!mm) continue;
            const d = +(mm[1] + mm[3] + mm[4]); if (d <= cur) continue; let abs; try { abs = new URL(h, r.url || pg).href; } catch { continue; } if (!found.has(abs)) found.set(abs, d); } } catch {} }
        const list = [...found].sort((a, c) => c[1] - a[1]).slice(0, 3);
        const tested = await Promise.all(list.map(async ([url, d]) => ({ ...(await test(url)), date: d })));
        return json({ current: cur, newer: tested.filter((x) => x.ok) });
      }
      return json({ error: 'urls ou dated attendu' }, 400);
    }
    // Ajout / mise à jour de sources sans effacer les autres
    if (p === '/feeds' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const add = await req.json();
      if (!Array.isArray(add)) return json({ error: 'tableau attendu' }, 400);
      const cfg = await getConfig(env), byId = new Map(cfg.map((f) => [f.id, f]));
      add.forEach((f) => f && f.id && f.url && byId.set(f.id, { ...byId.get(f.id), ...f }));
      await env.CFG.put('feeds', JSON.stringify([...byId.values()]));
      await queue(env, add.filter((f) => f.kind === 'static').map((f) => f.id));
      kick(env, ctx);
      return json({ ok: true, count: byId.size, added: add.length });
    }
    // Test (et enregistrement) d'une clé API pour une source
    if (/^\/feeds\/[^/]+\/key$/.test(p) && (req.method === 'POST' || req.method === 'DELETE')) {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const id = decodeURIComponent(p.split('/')[2]), cfg = await getConfig(env), f = cfg.find((x) => x.id === id);
      if (!f) return json({ error: 'introuvable' }, 404);
      if (req.method === 'DELETE') { delete f.auth; delete f.headers; await env.CFG.put('feeds', JSON.stringify(cfg)); return json({ ok: true, removed: true }); }
      const b = await req.json();
      const auth = { type: b.type === 'query' ? 'query' : 'header', name: String(b.name || (b.type === 'query' ? 'apikey' : 'Authorization')).trim(), prefix: b.prefix ?? '', value: String(b.value || '').trim() };
      if (!auth.value) return json({ ok: false, message: 'Clé vide' }, 400);
      const test = { ...f, headers: undefined, auth };
      const [tu, th] = withAuth(test, f.url, f.kind === 'static' ? { Range: 'bytes=0-1023' } : {});
      let r, bytes = 0, msg;
      try {
        r = await fetch(tu, { headers: th, redirect: 'follow' });
        const buf = new Uint8Array(await r.arrayBuffer()); bytes = buf.length;
        const ok = r.ok && bytes > 0 && (f.kind !== 'static' || (buf[0] === 0x50 && buf[1] === 0x4b));
        msg = ok ? (f.kind === 'static' ? 'Clé valide : le fichier GTFS est accessible.' : 'Clé valide : le flux temps réel répond (' + bytes + ' octets).')
          : r.status === 401 || r.status === 403 ? 'Clé refusée par le serveur (' + r.status + ').'
          : r.status === 429 ? 'Trop de requêtes (429) : la clé semble valide mais la limite est atteinte, réessaie plus tard.'
          : !r.ok ? 'Le serveur répond ' + r.status + '.' : 'Réponse inattendue (ce n’est pas un fichier GTFS / GTFS-RT).';
        if (ok && b.save !== false) {
          f.auth = { ...auth, ok: true, at: new Date().toISOString() }; delete f.headers;
          await env.CFG.put('feeds', JSON.stringify(cfg));
          if (f.kind === 'static') { await queue(env, [f.id]); kick(env, ctx); }
        }
        return json({ ok, status: r.status, bytes, message: msg, saved: ok && b.save !== false });
      } catch (e) { return json({ ok: false, message: 'Erreur réseau : ' + e.message }); }
    }

    // Modification d'une source (nom, en-têtes pour clé API…)
    if (p.startsWith('/feeds/') && req.method === 'PATCH') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const id = decodeURIComponent(p.slice(7)), patch = await req.json(), cfg = await getConfig(env), f = cfg.find((x) => x.id === id);
      if (!f) return json({ error: 'introuvable' }, 404);
      for (const k of ['name', 'url', 'headers', 'license', 'attribution', 'country', 'network', 'city', 'modes', 'needsKey', 'authInfo', 'authType', 'authName', 'authPrefix']) if (k in patch) f[k] = patch[k];
      if ('rtGap' in patch) { const g = Math.round(+patch.rtGap); if (!(g >= 10 && g <= 86400)) return json({ error: 'rafraîchissement entre 10 s et 24 h' }, 400); f.rtGap = g; }
      await env.CFG.put('feeds', JSON.stringify(cfg));
      return json({ ok: true, feed: f });
    }
    // Suppression groupée (ex. tout un pays) : retrait immédiat, nettoyage des index par le cron
    if (p === '/feeds/delete' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const ids = (await req.json()).ids || [];
      if (!ids.length) return json({ error: 'aucune source' }, 400);
      const n = await deleteFeeds(env, ids); cleanup(env, ctx);
      return json({ ok: true, removed: n });
    }
    // Suppression d'une source et de tous ses fichiers
    if (p.startsWith('/feeds/') && req.method === 'DELETE') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const id = decodeURIComponent(p.slice(7));
      await deleteFeeds(env, [id]); cleanup(env, ctx);
      return json({ ok: true, removed: 1, message: 'Source supprimée : traitement en cours arrêté, fichiers R2 effacés' });
    }
    if (p === '/refresh' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const one = url.searchParams.get('id');
      if (one) {
        const f = (await getConfig(env)).find((x) => x.id === one);
        if (!f) return json({ error: 'introuvable' }, 404);
        await setStatus(env, f.id, null); await queue(env, [f.id]); kick(env, ctx);
        return json({ ok: true, message: 'Mise à jour de ' + f.name + ' lancée' });
      }
      await queue(env, (await getConfig(env)).filter((f) => f.kind === 'static').map((f) => f.id));
      kick(env, ctx);
      return json({ ok: true, message: viaGithub(env) ? 'Mise à jour confiée à GitHub Actions' : 'Mise à jour lancée : ' + (+env.BATCH || 10) + ' sources par minute' });
    }

    return json({ routes: ['/feeds', 'POST /feeds', 'PATCH|DELETE /feeds/:id', '/gtfs/:id.zip', '/rt/:id', 'PUT /config', 'POST /refresh?id=&force=1', '/api/v5/…'] });
  },

  // Cron : mise à jour automatique
  async scheduled(event, env, ctx) {
    env = withCfg(env);
    const min = new Date(event.scheduledTime || Date.now()).getUTCMinutes();
    ctx.waitUntil(pollRt(env).catch((e) => console.log('GTFS-RT : ' + e.message))); // chaque minute, 2 passages (0 s et 30 s)
    ctx.waitUntil(publishPub(env).catch((e) => console.log('pub : ' + e.message))); // liste des sources → compartiment public
    if (min % 5 === 0) ctx.waitUntil(sweepGtfs(env).catch(() => {})); // .zip de sources supprimées
    if (min % 10 === 0) ctx.waitUntil((viaGithub(env) ? Promise.resolve() : emptyTrash(env, 100).catch(() => {})).then(() => (viaGithub(env) ? null : runBatch(env))));
  },
};

// Copie publique de la liste des sources (sans clés ni en-têtes privés), de la liste des fichiers de
// recherche, et du fichier de démarrage groupé pub/start.json : il réunit en UN fichier du compartiment
// public tous les petits fichiers lus à l'ouverture (listes, meta.json et fichiers de recherche de chaque
// source, index des pays, manifestes adresses & lieux, couleurs Europe). L'app le lit directement sur R2,
// en une seule demande, sans passer par le Worker. Écrits seulement quand quelque chose a changé
// (empreintes vérifiées par head, sans relire les contenus chaque minute).
async function publishPub(env) {
  const [cfg, st] = await Promise.all([getConfig(env), getStatus(env)]);
  const feedsArr = cfg.map(({ auth, headers, ...f }) => f);
  const searchArr = cfg.filter((f) => f.kind === 'static' && st[f.id]?.search).map((f) => ({ id: f.id, c: f.country || '', n: st[f.id].search, at: st[f.id].at }));
  const feeds = JSON.stringify(feedsArr), search = JSON.stringify(searchArr);
  const headKeys = [...cfg.filter((f) => f.kind === 'static').flatMap((f) => [`idx/${f.id}/meta.json`, `idx/${f.id}/search.json`]), 'geo/index.json'];
  const heads = await Promise.all(headKeys.map(async (k) => { const h = await env.BUCKET.head(k).catch(() => null); return k + '=' + (h ? (h.httpEtag || '') + ':' + (h.size || 0) : '-'); }));
  const sig = [feeds, search, ...heads].join('|').split('').reduce((h, c) => (Math.imul(h, 31) + c.charCodeAt(0)) | 0, 0) + ':' + feeds.length + ':' + search.length;
  if ((await env.CFG.get('pub_sig')) === sig) return;
  const files = { 'pub/feeds.json': feedsArr, 'pub/search.json': searchArr };
  const readJson = async (k) => { const o = await env.BUCKET.get(k).catch(() => null); return o ? gunzipJson(o).catch(() => null) : null; };
  await Promise.all(cfg.filter((f) => f.kind === 'static').map(async (f) => {
    const [meta, srch] = await Promise.all([readJson(`idx/${f.id}/meta.json`), readJson(`idx/${f.id}/search.json`)]);
    if (meta) files[`idx/${f.id}/meta.json`] = meta;
    if (srch) files[`idx/${f.id}/search.json`] = srch;
  }));
  const geoIndex = await readJson('geo/index.json');
  if (geoIndex) {
    files['geo/index.json'] = geoIndex;
    await Promise.all(Object.keys(geoIndex.countries || {}).map(async (cc) => {
      if (cc === 'EU') { const colors = await readJson('geo/EU/colors.json'); if (colors) files['geo/EU/colors.json'] = colors; return; }
      const man = await readJson(`geo/${cc}/manifest.json`);
      if (man) files[`geo/${cc}/manifest.json`] = man;
    }));
  }
  const bundle = JSON.stringify({ v: 1, at: Date.now(), files });
  const gz = await new Response(new Blob([bundle]).stream().pipeThrough(new CompressionStream('gzip'))).arrayBuffer();
  const o = { httpMetadata: { contentType: 'application/json', cacheControl: 'public, max-age=30' } };
  await env.BUCKET.put('pub/feeds.json', feeds, o); await env.BUCKET.put('pub/search.json', search, o);
  await env.BUCKET.put('pub/start.json', gz, { httpMetadata: { contentType: 'application/json', contentEncoding: 'gzip', cacheControl: 'public, max-age=30' } });
  await env.CFG.put('pub_sig', sig);
}
// geo/index.json est compressé (gzip) : décompression ici si besoin
async function gunzipJson(o) { let u = new Uint8Array(await o.arrayBuffer());
  if (u[0] === 0x1f && u[1] === 0x8b) u = new Uint8Array(await new Response(new Blob([u]).stream().pipeThrough(new DecompressionStream('gzip'))).arrayBuffer());
  else if (u[0] !== 0x7b && u[0] !== 0x5b) u = new Uint8Array(await new Response(new Blob([u]).stream().pipeThrough(new DecompressionStream('brotli'))).arrayBuffer()); // Brotli
  return JSON.parse(new TextDecoder().decode(u)); }
export default {
  async fetch(req, env, ctx) {
    // Toute erreur renvoie du JSON avec CORS (sinon le navigateur affiche « Load failed »)
    try { return await H.route(req, withCfg(withPub(env)), ctx); }
    catch (e) { return json({ error: 'Erreur du Worker : ' + e.message }, 500); }
  },
  scheduled: (e, env, ctx) => H.scheduled(e, withPub(env), ctx),
};
