import { buildIndex } from './gtfs.js';
import { handleApi } from './api.js';
import { withAuth } from './auth.js';

// Cloudflare Worker : stocke les GTFS sélectionnés dans R2 et les met à jour par cron.
// Binding : R2 "BUCKET" (config, GTFS, index). Secret ADMIN_TOKEN facultatif.

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,PUT,POST,PATCH,DELETE,OPTIONS',
  'Access-Control-Allow-Headers': 'Authorization,Content-Type',
};
const json = (d, s = 200) =>
  new Response(JSON.stringify(d), { status: s, headers: { ...CORS, 'Content-Type': 'application/json' } });
// Configuration rangée dans R2 (aucun espace KV à créer)
const r2kv = (B) => ({
  get: async (k) => { const o = await B.get('cfg/' + k); return o ? o.text() : null; },
  put: (k, v) => B.put('cfg/' + k, v),
});
const withCfg = (env) => (env.CFG ? env : { ...env, CFG: r2kv(env.BUCKET) });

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

async function getConfig(env) {
  return JSON.parse((await env.CFG.get('feeds')) || '[]');
}

// Télécharge un GTFS statique seulement s'il a changé (ETag / Last-Modified)
// État de toutes les sources dans un seul fichier (lecture rapide de /feeds)
async function getStatus(env) { return JSON.parse((await env.CFG.get('status')) || '{}'); }
async function setStatus(env, id, val) {
  const st = await getStatus(env);
  if (val === null) delete st[id]; else st[id] = val;
  await env.CFG.put('status', JSON.stringify(st));
}
async function refreshOne(env, f, force = false) {
  const res = await refreshInner(env, f, force).catch((e) => ({ id: f.id, status: 'erreur ' + e.message }));
  const m = JSON.parse((await env.CFG.get('meta:' + f.id)) || '{}');
  await setStatus(env, f.id, { ...res, at: new Date().toISOString(), updated: m.updated || null, running: false, pct: 100 });
  return res;
}
// Progression visible dans « Installées » pendant le traitement
const progressOf = (env, f) => async (pct, step) => {
  const st = await getStatus(env), cur = st[f.id] || {};
  st[f.id] = { ...cur, running: true, pct, step, at: cur.at || new Date().toISOString(), startedAt: pct <= 5 || !cur.running ? new Date().toISOString() : cur.startedAt };
  await env.CFG.put('status', JSON.stringify(st));
};
async function refreshInner(env, f, force) {
  const prog = progressOf(env, f);
  await prog(5, 'Téléchargement du fichier');
  if (/gbfs|gbfs\.json|free_bike|station_information/i.test(f.id + ' ' + f.url)) return { id: f.id, status: 'ignorée : ce n’est pas un GTFS (vélos / GBFS)' };
  const metaKey = 'meta:' + f.id;
  const meta = force ? {} : JSON.parse((await env.CFG.get(metaKey)) || '{}');
  const h = { 'User-Agent': 'BusDirect-GTFS-sync' };
  if (meta.etag) h['If-None-Match'] = meta.etag;
  if (meta.lastModified) h['If-Modified-Since'] = meta.lastModified;
  const [fu, fh] = withAuth(f, f.url, h);
  const r = await fetch(fu, { headers: fh, redirect: 'follow' });
  if (r.status === 401 || r.status === 403) return { id: f.id, status: 'erreur ' + r.status + ' : clé API manquante ou refusée' };
  if (r.status === 304) {
    const m = await env.BUCKET.get(`idx/${f.id}/meta.json`);
    if (m && (await m.json()).fmt === 2) return { id: f.id, status: 'inchangé' };
  }
  if (r.status === 304) { await buildIndex(env.BUCKET, f, prog); return { id: f.id, status: 'indexé' }; }
  if (!r.ok) return { id: f.id, status: 'erreur ' + r.status };
  // R2 exige une longueur connue : flux de longueur fixe si le serveur la donne, sinon lecture complète
  const len = +r.headers.get('Content-Length') || 0, enc = r.headers.get('Content-Encoding');
  let body;
  if (len && !enc) { const fl = new FixedLengthStream(len); r.body.pipeTo(fl.writable); body = fl.readable; }
  else body = await r.arrayBuffer();
  if (!(len || body.byteLength)) return { id: f.id, status: 'erreur fichier vide' };
  await env.BUCKET.put('gtfs/' + f.id + '.zip', body, {
    httpMetadata: { contentType: 'application/zip' },
    customMetadata: { source: f.url, license: f.license || '', attribution: f.attribution || '' },
  });
  await env.CFG.put(metaKey, JSON.stringify({
    etag: r.headers.get('ETag'),
    lastModified: r.headers.get('Last-Modified'),
    updated: new Date().toISOString(),
  }));
  await prog(30, 'Fichier enregistré, indexation…');
  const stats = await buildIndex(env.BUCKET, f, prog);
  return { id: f.id, status: 'mis à jour', ...stats };
}

// Traitement par petits lots : quelques sources par exécution (limites de Cloudflare).
// Le cron relance un lot chaque minute jusqu'à ce que tout soit à jour.
// Taille du lot réglable avec la variable BATCH (wrangler.toml), 10 par défaut.
const MAX_AGE = 20 * 3600e3, MAX_RUN_MS = 50e3;
async function runBatch(env) {
  const BATCH = +env.BATCH || 10, t0 = Date.now();
  // Verrou : évite que deux exécutions traitent les mêmes sources en même temps
  const lock = +((await env.CFG.get('lock')) || 0);
  if (Date.now() - lock < 3 * 60e3) return [];
  await env.CFG.put('lock', String(Date.now()));
  const feeds = (await getConfig(env)).filter((f) => f.kind === 'static');
  const st = await getStatus(env), pending = JSON.parse((await env.CFG.get('pending')) || '[]');
  const now = Date.now(), byId = new Map(feeds.map((f) => [f.id, f]));
  const todo = [...new Set([...pending.filter((id) => byId.has(id)),
    ...feeds.filter((f) => !st[f.id]).map((f) => f.id),
    ...feeds.filter((f) => st[f.id]?.running && now - +new Date(st[f.id].startedAt) > 5 * 60e3).map((f) => f.id), // interrompues
    ...feeds.filter((f) => st[f.id] && now - +new Date(st[f.id].at) > MAX_AGE).sort((a, b) => +new Date(st[a.id].at) - +new Date(st[b.id].at)).map((f) => f.id)])];
  const lot = todo.slice(0, BATCH), res = [];
  const done = [];
  for (const id of lot) {
    if (Date.now() - t0 > MAX_RUN_MS) break; // le reste passera à la minute suivante
    res.push(await refreshOne(env, byId.get(id), pending.includes(id))); done.push(id);
  }
  const left = JSON.parse((await env.CFG.get('pending')) || '[]').filter((id) => !done.includes(id));
  await env.CFG.put('lock', '0');
  await env.CFG.put('pending', JSON.stringify(left));
  const prev = JSON.parse((await env.CFG.get('lastRun')) || 'null');
  await env.CFG.put('lastRun', JSON.stringify({ at: new Date().toISOString(), res, remaining: Math.max(0, todo.length - done.length), batch: BATCH, prev: prev?.at || null }));
  return res;
}
// Efface peu à peu les index des sources supprimées (limites de Cloudflare)
async function emptyTrash(env, max = 400) {
  const trash = JSON.parse((await env.CFG.get('trash')) || '[]');
  let ops = 0;
  while (trash.length && ops < max) {
    const l = await env.BUCKET.list({ prefix: `idx/${trash[0]}/`, limit: 1000 }); ops++;
    if (!l.objects.length) { trash.shift(); continue; }
    await env.BUCKET.delete(l.objects.map((o) => o.key)); ops++;
  }
  await env.CFG.put('trash', JSON.stringify(trash));
}
async function queue(env, ids) {
  const p = JSON.parse((await env.CFG.get('pending')) || '[]');
  await env.CFG.put('pending', JSON.stringify([...new Set([...ids, ...p])]));
}

const H = {
  async route(req, env, ctx) {
    if (req.method === 'OPTIONS') return new Response(null, { headers: CORS });
    const url = new URL(req.url);
    const p = url.pathname;

    // Liste publique des sources + attribution (obligatoire en CC BY 4.0)
    if (p === '/feeds' && req.method === 'GET') {
      const [cfg, st, pend] = await Promise.all([getConfig(env), getStatus(env), env.CFG.get('pending')]);
      const pending = new Set(JSON.parse(pend || '[]')), sizes = {};
      let cursor;
      do { const l = await env.BUCKET.list({ prefix: 'gtfs/', cursor, limit: 1000 }); l.objects.forEach((o) => (sizes[o.key.slice(5, -4)] = o.size)); cursor = l.truncated ? l.cursor : null; } while (cursor);
      const out = cfg.map((f) => ({
        id: f.id, name: f.name, country: f.country, kind: f.kind,
        license: f.license, attribution: f.attribution, source: f.url,
        needsKey: !!f.needsKey, hasKey: !!((f.auth && f.auth.value) || f.headers), keyOk: f.auth?.ok ?? null, keyAt: f.auth?.at || null,
        authInfo: f.authInfo || '', authType: f.auth?.type || f.authType || '', authName: f.auth?.name || f.authName || '', authPrefix: f.auth?.prefix ?? f.authPrefix ?? '',
        network: f.network, city: f.city, modes: f.modes, licenseUrl: f.licenseUrl,
        url: f.kind === 'static' ? `${url.origin}/gtfs/${f.id}.zip` : `${url.origin}/rt/${f.id}`,
        updated: st[f.id]?.updated || null,
        stat: st[f.id] || null, queued: pending.has(f.id),
        size: f.kind === 'static' ? sizes[f.id] || null : null,
      }));
      return json({ feeds: out, lastRun: JSON.parse((await env.CFG.get('lastRun')) || 'null') });
    }

    // GTFS statique depuis R2
    if (p.startsWith('/gtfs/')) {
      const obj = await env.BUCKET.get(p.slice(1));
      if (!obj) return json({ error: 'introuvable' }, 404);
      return new Response(obj.body, {
        headers: { ...CORS, 'Content-Type': 'application/zip', 'Cache-Control': 'public, max-age=3600', ETag: obj.httpEtag },
      });
    }

    // GTFS-RT : proxy avec cache court (20 s)
    if (p.startsWith('/rt/')) {
      const f = (await getConfig(env)).find((x) => x.id === p.slice(4) && x.kind === 'rt');
      if (!f) return json({ error: 'introuvable' }, 404);
      const cache = caches.default;
      let r = await cache.match(req);
      if (!r) {
        const [ru, rh] = withAuth(f);
        const up = await fetch(ru, { headers: rh });
        r = new Response(up.body, { status: up.status, headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'Cache-Control': 'public, max-age=20' } });
        ctx.waitUntil(cache.put(req, r.clone()));
      }
      return r;
    }

    // Espace utilisé dans R2 (total, par type, par source)
    if (p === '/storage') {
      const by = { gtfs: 0, index: 0, config: 0, autre: 0 }, per = {};
      let total = 0, count = 0, cursor;
      do {
        const l = await env.BUCKET.list({ cursor, limit: 1000 });
        for (const o of l.objects) {
          total += o.size; count++;
          const k = o.key, id = k.startsWith('gtfs/') ? k.slice(5).replace(/\.zip$/, '') : k.startsWith('idx/') ? k.split('/')[1] : null;
          by[k.startsWith('gtfs/') ? 'gtfs' : k.startsWith('idx/') ? 'index' : k.startsWith('cfg/') ? 'config' : 'autre'] += o.size;
          if (id) per[id] = (per[id] || 0) + o.size;
        }
        cursor = l.truncated ? l.cursor : null;
      } while (cursor);
      const FREE = 10 * 1e9; // offre gratuite R2 : 10 Go
      return json({ total, count, by, per, free: FREE, available: Math.max(0, FREE - total) }, 200, { 'Cache-Control': 'no-store' });
    }

    // Taille d'un fichier distant (HEAD, sinon requête d'un seul octet)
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
      if (!['storage.googleapis.com', 'transit.land', 'api.github.com', 'raw.githubusercontent.com', 'gtfs.zone', 'files.mobilitydatabase.org', 'opendata.swiss', 'transport.data.gouv.fr'].some((x) => h === x || h.endsWith('.' + x))) return json({ error: 'hôte refusé' }, 403);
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
    // Ajout / mise à jour de sources sans effacer les autres
    if (p === '/feeds' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const add = await req.json();
      if (!Array.isArray(add)) return json({ error: 'tableau attendu' }, 400);
      const cfg = await getConfig(env), byId = new Map(cfg.map((f) => [f.id, f]));
      add.forEach((f) => f && f.id && f.url && byId.set(f.id, { ...byId.get(f.id), ...f }));
      await env.CFG.put('feeds', JSON.stringify([...byId.values()]));
      await queue(env, add.filter((f) => f.kind === 'static').map((f) => f.id));
      ctx.waitUntil(runBatch(env));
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
          if (f.kind === 'static') ctx.waitUntil(refreshOne(env, f, true));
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
      await env.CFG.put('feeds', JSON.stringify(cfg));
      return json({ ok: true, feed: f });
    }
    // Suppression groupée (ex. tout un pays) : retrait immédiat, nettoyage des index par le cron
    if (p === '/feeds/delete' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const ids = new Set((await req.json()).ids || []);
      if (!ids.size) return json({ error: 'aucune source' }, 400);
      const cfg = await getConfig(env);
      await env.CFG.put('feeds', JSON.stringify(cfg.filter((f) => !ids.has(f.id))));
      const st = await getStatus(env); ids.forEach((id) => delete st[id]); await env.CFG.put('status', JSON.stringify(st));
      const keys = [...ids].flatMap((id) => ['gtfs/' + id + '.zip', 'cfg/meta:' + id, 'idx/' + id + '/meta.json']);
      for (let i = 0; i < keys.length; i += 1000) await env.BUCKET.delete(keys.slice(i, i + 1000));
      const trash = JSON.parse((await env.CFG.get('trash')) || '[]');
      await env.CFG.put('trash', JSON.stringify([...new Set([...trash, ...ids])]));
      ctx.waitUntil(emptyTrash(env));
      return json({ ok: true, removed: ids.size });
    }
    // Suppression d'une source et de tous ses fichiers
    if (p.startsWith('/feeds/') && req.method === 'DELETE') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const id = decodeURIComponent(p.slice(7)), cfg = await getConfig(env);
      await env.CFG.put('feeds', JSON.stringify(cfg.filter((f) => f.id !== id)));
      const keys = ['gtfs/' + id + '.zip', 'cfg/meta:' + id];
      await setStatus(env, id, null);
      let cursor;
      do { const l = await env.BUCKET.list({ prefix: `idx/${id}/`, cursor }); keys.push(...l.objects.map((o) => o.key)); cursor = l.truncated ? l.cursor : null; } while (cursor);
      for (let i = 0; i < keys.length; i += 1000) await env.BUCKET.delete(keys.slice(i, i + 1000));
      return json({ ok: true, removed: keys.length });
    }
    if (p === '/refresh' && req.method === 'POST') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const one = url.searchParams.get('id');
      if (one) {
        const f = (await getConfig(env)).find((x) => x.id === one);
        if (!f) return json({ error: 'introuvable' }, 404);
        ctx.waitUntil(refreshOne(env, f, url.searchParams.get('force') === '1'));
        await setStatus(env, f.id, null);
        return json({ ok: true, message: 'Mise à jour de ' + f.name + ' lancée' });
      }
      await queue(env, (await getConfig(env)).filter((f) => f.kind === 'static').map((f) => f.id));
      ctx.waitUntil(runBatch(env));
      return json({ ok: true, message: 'Mise à jour lancée : ' + (+env.BATCH || 10) + ' sources par minute' });
    }

    return json({ routes: ['/feeds', 'POST /feeds', 'PATCH|DELETE /feeds/:id', '/gtfs/:id.zip', '/rt/:id', 'PUT /config', 'POST /refresh?id=&force=1', '/api/v5/…'] });
  },

  // Cron : mise à jour automatique
  async scheduled(event, env, ctx) {
    env = withCfg(env);
    ctx.waitUntil(emptyTrash(env, 100).then(() => runBatch(env)));
  },
};

export default {
  async fetch(req, env, ctx) {
    // Toute erreur renvoie du JSON avec CORS (sinon le navigateur affiche « Load failed »)
    try { return await H.route(req, withCfg(env), ctx); }
    catch (e) { return json({ error: 'Erreur du Worker : ' + e.message }, 500); }
  },
  scheduled: (e, env, ctx) => H.scheduled(e, env, ctx),
};
