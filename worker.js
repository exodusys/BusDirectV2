import { buildIndex } from './gtfs.js';
import { handleApi } from './api.js';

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
async function refreshOne(env, f, force = false) {
  const res = await refreshInner(env, f, force).catch((e) => ({ id: f.id, status: 'erreur ' + e.message }));
  await env.CFG.put('stat:' + f.id, JSON.stringify({ ...res, at: new Date().toISOString() }));
  return res;
}
async function refreshInner(env, f, force) {
  const metaKey = 'meta:' + f.id;
  const meta = force ? {} : JSON.parse((await env.CFG.get(metaKey)) || '{}');
  const h = { 'User-Agent': 'BusDirect-GTFS-sync' };
  if (meta.etag) h['If-None-Match'] = meta.etag;
  if (meta.lastModified) h['If-Modified-Since'] = meta.lastModified;
  const r = await fetch(f.url, { headers: { ...h, ...(f.headers || {}) }, redirect: 'follow' });
  if (r.status === 304) {
    const m = await env.BUCKET.get(`idx/${f.id}/meta.json`);
    if (m && (await m.json()).fmt === 2) return { id: f.id, status: 'inchangé' };
  }
  if (r.status === 304) { await buildIndex(env.BUCKET, f); return { id: f.id, status: 'indexé' }; }
  if (!r.ok) return { id: f.id, status: 'erreur ' + r.status };
  await env.BUCKET.put('gtfs/' + f.id + '.zip', r.body, {
    httpMetadata: { contentType: 'application/zip' },
    customMetadata: { source: f.url, license: f.license || '', attribution: f.attribution || '' },
  });
  await env.CFG.put(metaKey, JSON.stringify({
    etag: r.headers.get('ETag'),
    lastModified: r.headers.get('Last-Modified'),
    updated: new Date().toISOString(),
  }));
  const stats = await buildIndex(env.BUCKET, f);
  return { id: f.id, status: 'mis à jour', ...stats };
}

async function refreshAll(env) {
  const feeds = (await getConfig(env)).filter((f) => f.kind === 'static');
  const res = [];
  for (const f of feeds) {
    res.push(await refreshOne(env, f));
  }
  await env.CFG.put('lastRun', JSON.stringify({ at: new Date().toISOString(), res }));
  return res;
}

export default {
  async fetch(req, env, ctx) {
    env = withCfg(env);
    if (req.method === 'OPTIONS') return new Response(null, { headers: CORS });
    const url = new URL(req.url);
    const p = url.pathname;

    // Liste publique des sources + attribution (obligatoire en CC BY 4.0)
    if (p === '/feeds' && req.method === 'GET') {
      const cfg = await getConfig(env);
      const out = await Promise.all(cfg.map(async (f) => ({
        id: f.id, name: f.name, country: f.country, kind: f.kind,
        license: f.license, attribution: f.attribution, source: f.url,
        network: f.network, city: f.city, modes: f.modes, licenseUrl: f.licenseUrl,
        url: f.kind === 'static' ? `${url.origin}/gtfs/${f.id}.zip` : `${url.origin}/rt/${f.id}`,
        updated: JSON.parse((await env.CFG.get('meta:' + f.id)) || '{}').updated || null,
        stat: JSON.parse((await env.CFG.get('stat:' + f.id)) || 'null'),
        size: f.kind === 'static' ? (await env.BUCKET.head('gtfs/' + f.id + '.zip'))?.size || null : null,
      })));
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
        const up = await fetch(f.url, { headers: { 'User-Agent': 'BusDirect-GTFS-sync' } });
        r = new Response(up.body, { status: up.status, headers: { ...CORS, 'Content-Type': 'application/x-protobuf', 'Cache-Control': 'public, max-age=20' } });
        ctx.waitUntil(cache.put(req, r.clone()));
      }
      return r;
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
      const up = await fetch(target);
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
      ctx.waitUntil((async () => { for (const f of add) if (f.kind === 'static') await refreshOne(env, f); })());
      return json({ ok: true, count: byId.size, added: add.length });
    }
    // Modification d'une source (nom, en-têtes pour clé API…)
    if (p.startsWith('/feeds/') && req.method === 'PATCH') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const id = decodeURIComponent(p.slice(7)), patch = await req.json(), cfg = await getConfig(env), f = cfg.find((x) => x.id === id);
      if (!f) return json({ error: 'introuvable' }, 404);
      for (const k of ['name', 'url', 'headers', 'license', 'attribution', 'country', 'network', 'city', 'modes']) if (k in patch) f[k] = patch[k];
      await env.CFG.put('feeds', JSON.stringify(cfg));
      return json({ ok: true, feed: f });
    }
    // Suppression d'une source et de tous ses fichiers
    if (p.startsWith('/feeds/') && req.method === 'DELETE') {
      if (!(await authed(req, env))) return json({ error: 'non autorisé' }, 401);
      const id = decodeURIComponent(p.slice(7)), cfg = await getConfig(env);
      await env.CFG.put('feeds', JSON.stringify(cfg.filter((f) => f.id !== id)));
      const keys = ['gtfs/' + id + '.zip', 'cfg/meta:' + id, 'cfg/stat:' + id];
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
        return json({ ok: true, message: 'Mise à jour de ' + f.name + ' lancée' });
      }
      ctx.waitUntil(refreshAll(env));
      return json({ ok: true, message: 'Mise à jour lancée en arrière-plan' });
    }

    return json({ routes: ['/feeds', 'POST /feeds', 'PATCH|DELETE /feeds/:id', '/gtfs/:id.zip', '/rt/:id', 'PUT /config', 'POST /refresh?id=&force=1', '/api/v5/…'] });
  },

  // Cron : mise à jour automatique
  async scheduled(event, env, ctx) {
    env = withCfg(env);
    ctx.waitUntil(refreshAll(env));
  },
};
