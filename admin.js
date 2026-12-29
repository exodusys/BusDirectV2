// Administration BusDirect sans Worker : la page Sources parle directement à R2
// (requêtes S3 signées SigV4 avec les clés R2 saisies dans les réglages, gardées
// sur l'appareil) et à l'API GitHub (déclenchement/arrêt des workflows).
// Elle intercepte les demandes vers l'origine fictive https://busdirect.local
// utilisées par sources.html et les sert localement, comme le faisait le Worker.
(function () {
  'use strict';
  const LS = (k) => { try { return localStorage.getItem('bdsrc_' + k) || ''; } catch (e) { return ''; } };
  const PUBLIC_BASE = 'https://pub-a30426a765f644d5abe4071160287a10.r2.dev';
  const PRIV = 'busdirect-gtfs', PUB = 'busdirect-public';
  const realFetch = window.fetch.bind(window);
  const json = (d, s = 200) => new Response(JSON.stringify(d), { status: s, headers: { 'Content-Type': 'application/json' } });
  const err = (m, s = 400) => json({ error: m }, s);

  // ---------- R2 signé (SigV4) ----------
  function creds() {
    const acc = (LS('r2acc').match(/[0-9a-f]{32}/i) || [])[0];
    const key = LS('r2key').replace(/\s+/g, ''), secret = LS('r2sec').replace(/\s+/g, '');
    return acc && key && secret ? { acc, key, secret } : null;
  }
  const enc = new TextEncoder();
  const hex = (buf) => [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, '0')).join('');
  const sha256 = async (data) => hex(await crypto.subtle.digest('SHA-256', typeof data === 'string' ? enc.encode(data) : data));
  async function hmac(key, data) {
    const k = await crypto.subtle.importKey('raw', typeof key === 'string' ? enc.encode(key) : key, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
    return crypto.subtle.sign('HMAC', k, enc.encode(data));
  }
  const escSeg = (s) => encodeURIComponent(s).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase());
  async function sign(method, bucket, key, query, payloadHash, contentType) {
    const c = creds(); if (!c) throw new Error('Configure le compte R2 et ses clés dans les réglages (onglet Catalogues).');
    const host = c.acc + '.r2.cloudflarestorage.com';
    const now = new Date(), amz = now.toISOString().replace(/[:-]|\.\d{3}/g, ''), day = amz.slice(0, 8);
    const uri = '/' + bucket + (key ? '/' + key.split('/').map(escSeg).join('/') : '');
    const qs = Object.entries(query || {}).sort().map(([k, v]) => escSeg(k) + '=' + escSeg(v == null ? '' : v)).join('&');
    const headers = { host, 'x-amz-content-sha256': payloadHash, 'x-amz-date': amz };
    if (contentType) headers['content-type'] = contentType;
    const names = Object.keys(headers).sort();
    const canon = [method, uri, qs, names.map((n) => n + ':' + headers[n] + '\n').join(''), names.join(';'), payloadHash].join('\n');
    const scope = day + '/auto/s3/aws4_request';
    const toSign = 'AWS4-HMAC-SHA256\n' + amz + '\n' + scope + '\n' + (await sha256(canon));
    let k = await hmac('AWS4' + c.secret, day); k = await hmac(k, 'auto'); k = await hmac(k, 's3'); k = await hmac(k, 'aws4_request');
    const sig = hex(await hmac(k, toSign));
    return { url: 'https://' + host + uri + (qs ? '?' + qs : ''),
      headers: { Authorization: 'AWS4-HMAC-SHA256 Credential=' + c.key + '/' + scope + ', SignedHeaders=' + names.join(';') + ', Signature=' + sig,
        'x-amz-date': amz, 'x-amz-content-sha256': payloadHash, ...(contentType ? { 'Content-Type': contentType } : {}) } };
  }
  async function s3(method, bucket, key, opt = {}) {
    const body = opt.body;
    const bytes = body == null ? null : typeof body === 'string' ? enc.encode(body)
      : body instanceof Uint8Array ? body : body instanceof ArrayBuffer ? new Uint8Array(body) : null;
    const hash = bytes ? await sha256(bytes) : 'UNSIGNED-PAYLOAD';
    const s = await sign(method, bucket, key, opt.query, hash, opt.contentType);
    return realFetch(s.url, { method, headers: { ...s.headers, ...(opt.headers || {}) }, body: bytes || body || undefined });
  }
  const bucketFor = (k) => /^(idx|geo|rt|pub)\//.test(k) ? PUB : PRIV;
  const xmlUn = (s) => s.replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, '&');
  // Interface « bucket » compatible avec refresh.js/publish.js (get/head/put/delete/list)
  const B = {
    async get(k, opt = {}) {
      const r = await s3('GET', bucketFor(k), k, opt.range ? { headers: { Range: 'bytes=' + opt.range.offset + '-' + (opt.range.offset + opt.range.length - 1) } } : {});
      if (r.status === 404) return null;
      if (!r.ok) throw new Error('R2 ' + r.status + ' sur ' + k);
      const buf = await r.arrayBuffer();
      const meta = {}; r.headers.forEach((v, n) => { if (n.startsWith('x-amz-meta-')) meta[n.slice(11)] = v; });
      return { size: buf.byteLength, httpEtag: r.headers.get('etag') || '', customMetadata: meta,
        httpMetadata: { contentType: r.headers.get('content-type') || '', contentEncoding: r.headers.get('content-encoding') || '' },
        arrayBuffer: async () => buf, text: async () => new TextDecoder().decode(buf),
        json: async () => JSON.parse(new TextDecoder().decode(buf)) };
    },
    async head(k) {
      const r = await s3('HEAD', bucketFor(k), k);
      if (r.status === 404) return null;
      if (!r.ok) throw new Error('R2 ' + r.status + ' sur ' + k);
      const meta = {}; r.headers.forEach((v, n) => { if (n.startsWith('x-amz-meta-')) meta[n.slice(11)] = v; });
      return { size: +r.headers.get('content-length') || 0, httpEtag: r.headers.get('etag') || '', customMetadata: meta,
        httpMetadata: { contentType: r.headers.get('content-type') || '', contentEncoding: r.headers.get('content-encoding') || '' } };
    },
    async put(k, v, opt = {}) {
      const r = await s3('PUT', bucketFor(k), k, { body: v, contentType: opt.httpMetadata?.contentType || 'application/json', headers: { ...(opt.httpMetadata?.cacheControl ? { 'Cache-Control': opt.httpMetadata.cacheControl } : {}), ...(opt.httpMetadata?.contentEncoding ? { 'Content-Encoding': opt.httpMetadata.contentEncoding } : {}) } });
      if (!r.ok) throw new Error('R2 ' + r.status + ' en écrivant ' + k);
    },
    async delete(keys) {
      keys = [].concat(keys);
      let nx = 0; /* v384 : pool continu de 20 suppressions (avant : barrière à chaque lot de 20) */
      const fails = []; /* v441 : statut DELETE vérifié, avant ignoré (403 compté supprimé, journal « terminé » alors que R2 gardait les fichiers) */
      await Promise.all([...Array(Math.min(20, keys.length || 1))].map(async () => {
        while (nx < keys.length) { const k = keys[nx++];
          try { const r = await s3('DELETE', bucketFor(k), k); if (!r.ok && r.status !== 404) fails.push(k + ' : R2 ' + r.status); }
          catch (e) { fails.push(k + ' : ' + e.message); } }
      }));
      if (fails.length) throw new Error(fails.length + '/' + keys.length + ' suppression(s) refusée(s) par R2 — ' + fails.slice(0, 3).join(' · ') + (fails.length > 3 ? '…' : ''));
    },
    async list({ prefix = '', cursor, limit = 1000 } = {}) {
      // Les préfixes publics et privés vivent dans deux compartiments : on fusionne si besoin
      const buckets = prefix ? [bucketFor(prefix)] : [PRIV, PUB];
      const out = { objects: [], truncated: false, cursor: null };
      for (const bk of buckets) {
        let tok = buckets.length === 1 ? cursor : undefined;
        do {
          const q = { 'list-type': '2', 'max-keys': String(limit) };
          if (prefix) q.prefix = prefix;
          if (tok) q['continuation-token'] = tok;
          const r = await s3('GET', bk, '', { query: q });
          if (!r.ok) throw new Error('R2 ' + r.status + ' en listant ' + (prefix || bk));
          const x = await r.text();
          for (const m of x.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
            const km = /<Key>([\s\S]*?)<\/Key>/.exec(m[1]), sm = /<Size>(\d+)<\/Size>/.exec(m[1]);
            if (km) out.objects.push({ key: xmlUn(km[1]), size: sm ? +sm[1] : 0 });
          }
          const trunc = /<IsTruncated>true<\/IsTruncated>/.test(x);
          const nm = /<NextContinuationToken>([\s\S]*?)<\/NextContinuationToken>/.exec(x);
          tok = trunc && nm ? xmlUn(nm[1]) : null;
          if (buckets.length === 1 && tok && out.objects.length >= limit) { out.truncated = true; out.cursor = tok; return out; }
        } while (tok);
      }
      return out;
    },
  };
  let cfgDropT = null; /* v527 : le Worker garde la config temps réel en objet durable,
     0 lecture R2 par appel ; toute écriture feeds/settings l'invalide (coalescé). */
  const cfgDrop = () => { clearTimeout(cfgDropT); cfgDropT = setTimeout(() =>
    realFetch('https://busdirectv2.zdhmch4gnb-2ab.workers.dev/cfg-drop', { method: 'POST' }).catch(() => {}), 1500); };
  const CFG = {
    get: async (k) => { const o = await B.get('cfg/' + k); return o ? o.text() : null; },
    put: async (k, v) => { const r = await B.put('cfg/' + k, v);
      if (k === 'feeds' || k === 'settings') cfgDrop(); return r; },
    delete: (k) => B.delete('cfg/' + k),
  };
  const env = () => ({ BUCKET: B, CFG });
  /* v505 : pays Adresses & lieux en parallèle, un statut par pays
     (cfg/geo_status_<pays>) fusionné ici pour Sources et la garde anti-double
     lancement ; geo_status reste le statut du plan puis du job final. */
  async function readGeoStatus() {
    const base = JSON.parse((await CFG.get('geo_status').catch(() => null)) || 'null');
    if (!base) return null;
    try {
      const l = await B.list({ prefix: 'cfg/geo_status_', limit: 100 });
      const frags = [];
      for (const o of l.objects || []) {
        const cc = o.key.slice('cfg/geo_status_'.length);
        if (!/^[A-Z]{2}$/.test(cc)) continue;
        const f = JSON.parse((await CFG.get('geo_status_' + cc).catch(() => null)) || 'null');
        if (f && (!base.run || f.run === base.run)) frags.push([cc, f]);
      }
      if (!frags.length) return base;
      const items = { ...(base.items || {}) }, done = new Set(base.done || []), errors = { ...(base.errors || {}) };
      let beat = base.beat || '', running = [];
      for (const [cc, f] of frags) {
        if (f.items?.[cc]) items[cc] = f.items[cc];
        for (const d of f.done || []) done.add(d);
        if (f.errors?.[cc]) errors[cc] = f.errors[cc];
        if (f.beat && f.beat > beat) beat = f.beat;
        if (f.running) running.push(cc);
      }
      return { ...base, items, done: [...done], errors, beat,
        running: !!base.running, current: running.join(', ') || base.current || null,
        step: running.length ? running.join(', ') + ' : préparation en parallèle' : base.step };
    } catch { return base; }
  }

  // ---------- Configuration (même format que cfg/* dans R2) ----------
  const getConfig = async () => JSON.parse((await CFG.get('feeds')) || '[]');
  const getStatus = async () => JSON.parse((await CFG.get('status')) || '{}');
  async function setStatus(id, val) {
    const st = await getStatus(); if (val) st[id] = { ...(st[id] || {}), ...val }; else delete st[id];
    await CFG.put('status', JSON.stringify(st));
  }
  async function queue(ids) {
    const p = JSON.parse((await CFG.get('pending')) || '[]');
    await CFG.put('pending', JSON.stringify([...new Set([...ids, ...p])]));
  }
  const getSettings = async () => ({ updateHours: 24, rtDays: 7, rtBlock: 1, rtSpread: 1, showMapBtn: true, ...JSON.parse((await CFG.get('settings')) || '{}') });
  async function sweepGtfs() {
    const installed = new Set((await getConfig()).map((f) => f.id)), doomed = [];
    let cursor; do { const l = await B.list({ prefix: 'gtfs/', cursor, limit: 1000 });
      for (const o of l.objects) if (!installed.has(o.key.slice(5).replace(/\.zip$/, ''))) doomed.push(o.key);
      cursor = l.truncated ? l.cursor : null; } while (cursor);
    if (doomed.length) await B.delete(doomed);
    return doomed.length;
  }
  async function deleteFeeds(ids) {
    const set = new Set(ids), cfg = await getConfig(), gone = cfg.filter((f) => set.has(f.id));
    await CFG.put('feeds', JSON.stringify(cfg.filter((f) => !set.has(f.id))));
    const st = await getStatus(); ids.forEach((id) => delete st[id]); await CFG.put('status', JSON.stringify(st));
    const pend = JSON.parse((await CFG.get('pending')) || '[]'); await CFG.put('pending', JSON.stringify(pend.filter((id) => !set.has(id))));
    try { const rt = JSON.parse((await CFG.get('rt_state')) || '{}'); ids.forEach((id) => delete rt[id]); await CFG.put('rt_state', JSON.stringify(rt)); } catch (e) {}
    const trash = JSON.parse((await CFG.get('trash')) || '[]');
    for (const f of gone) {
      const keys = ['gtfs/' + f.id + '.zip', 'idx/' + f.id + '/meta.json', 'idx/' + f.id + '/search.json', 'rt/' + f.id + '.pb', 'cfg/meta:' + f.id];
      await B.delete(keys).catch(() => {});
      if (f.kind === 'static' && !trash.includes(f.id)) trash.push(f.id);
    }
    await CFG.put('trash', JSON.stringify(trash));
    await sweepGtfs().catch(() => {});
    return gone.length;
  }

  // ---------- GitHub Actions ----------
  const ghRepo = () => (LS('ghrepo') || 'exodusys/BusDirectV2').trim();
  const ghTok = () => LS('ghtok').trim();
  async function gh(path, opt = {}) {
    if (!ghTok()) throw new Error('Jeton GitHub absent dans CE navigateur : colle-le dans les réglages Sources (onglet Catalogues) de cet appareil, puis relance. Sans lui, GitHub ne reçoit aucun lancement.');
    return realFetch('https://api.github.com/repos/' + ghRepo() + path, { ...opt,
      headers: { Authorization: 'Bearer ' + ghTok(), Accept: 'application/vnd.github+json', ...(opt.headers || {}) } });
  }
  // Déclenchement en workflow_dispatch : un jeton fin avec la seule permission
  // « Actions : Read and write » suffit (repository_dispatch exigerait « Contents : write »).
  const WF = { 'busdirect-index': [['workflow-busdirect-index.yml', 'busdirect-index.yml'], { what: 'gtfs' }],
               'busdirect-geo': [['workflow-busdirect-index.yml', 'busdirect-index.yml'], { what: 'adresses' }],
               'busdirect-usage': [['workflow-busdirect-index.yml', 'busdirect-index.yml'], { what: 'consommation' }],
               'busdirect-rt': [['workflow-busdirect-index.yml', 'busdirect-index.yml'], { what: 'temps-reel' }],
               'busdirect-publication': [['workflow-busdirect-index.yml', 'busdirect-index.yml'], { what: 'publication' }] };
  let ghBranch = null;
  async function ghErr(r) {
    let m = ''; try { m = (await r.json())?.message || ''; } catch (e) {}
    return 'GitHub ' + r.status + (m ? ' : ' + m : '') +
      (r.status === 401 ? ' — jeton invalide ou expiré dans ce navigateur'
       : r.status === 403 ? ' — le jeton n’a pas la permission « Actions : Read and write » sur ' + ghRepo()
       : r.status === 404 ? ' — dépôt ou workflow introuvable (' + ghRepo() + '), ou jeton sans accès à ce dépôt'
       : r.status === 422 ? ' — lancement refusé (branche ou entrées du workflow)' : '');
  }
  async function dispatch(type, verify) {
    const [files, inputs] = WF[type] || [];
    if (!files) throw new Error('workflow inconnu : ' + type);
    if (!ghBranch) { const r = await gh(''); if (!r.ok) throw new Error(await ghErr(r)); ghBranch = (await r.json()).default_branch || 'main'; }
    const t0 = Date.now() - 10000;
    let lastErr = '';
    for (const file of files) {
      const r = await gh('/actions/workflows/' + file + '/dispatches', { method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(inputs ? { ref: ghBranch, inputs } : { ref: ghBranch }) });
      if (r.ok) {
        if (!verify) return true;
        /* v481 : un 204 ne prouve pas qu'un run existe. On relit les runs
           jusqu'à voir celui-ci, sinon l'erreur est dite, pas masquée. */
        for (let i = 0; i < 6; i++) {
          await new Promise((ok) => setTimeout(ok, 2500));
          try {
            const rr = await gh('/actions/runs?event=workflow_dispatch&per_page=10');
            if (rr.ok) {
              const run = ((await rr.json()).workflow_runs || []).find((x) =>
                Date.parse(x.created_at) >= t0 && String(x.path || '').includes(file));
              if (run) return { id: run.id, url: run.html_url, status: run.status };
            }
          } catch (e) {}
        }
        throw new Error('GitHub a accepté le lancement mais aucun run n’est apparu en 15 s : vérifie l’onglet Actions du dépôt ' + ghRepo() + ' avant de relancer.');
      }
      lastErr = await ghErr(r);
      if (r.status !== 404) break; // 404 = ce nom de fichier n'existe pas : essayer l'autre
    }
    throw new Error(lastErr + ' (workflow .github/workflows/' + files[0] + ', branche ' + ghBranch + ')');
  }
  /* v481 : relance fiable — si une indexation tourne déjà, on la nomme au
     lieu d'en empiler une deuxième ; sinon dispatch vérifié par relecture. */
  const kickIndex = async () => {
    try {
      const runs = await indexRuns().catch(() => null);
      const busy = (runs || []).find((r) => (r.jobs || []).some((j) => /^index$/i.test(j.name || '')));
      if (busy) return { run: busy, already: true };
      return { run: await dispatch('busdirect-index', true) };
    } catch (e) { console.warn(e.message); return { error: e.message }; }
  };
  /* v417 (Chris) : bouton de publication manuelle dans Sources (remplace la
     suppression v380) + lancement automatique une seule fois quand la signature
     publiée (cfg/pub_sig, écrite par publish.js) ne correspond plus à la version
     du code déployé, c'est-à-dire après une modification des fichiers qui
     changent le format publié. À bumper avec la signature de publish.js et
     BD_PUB_VER de sources.html à chaque changement de format publié.
     Garde anti-boucle : cfg/pub_launch garde la version déjà lancée en
     automatique ; tant que la signature n'a pas rattrapé, on ne relance pas.
     Le bouton manuel, lui, peut toujours relancer. */
  const PUB_VER = 'v501'; /* v501 : bundle canonique, copies supprimées automatiquement à la publication */ /* v455 : bundle régions */ /* v447 : déjà installé sauté par fichier */ /* v444 : garde base couleurs dans le commun */ /* v441 : suppressions R2 vérifiées (statut + relecture), échecs nommés dans le journal */ /* v440 : anciens groupés régions détectés par en-tête et supprimables au bouton Nettoyage même pays coché, commun publié requis */ /* v439 : groupés sans duplication (commun pays séparé, régions geo seules) + nettoyage complet des désélectionnés */ /* v438 : aligné sur la signature publish.js v437 (oublié en v437, resté v425 : le lancement automatique ne partait jamais, les groupés orphelins n'étaient pas supprimés) */
  async function publicationState() {
    const sig = (await CFG.get('pub_sig').catch(() => null)) || '';
    const published = (sig.match(/^v\d+/) || [null])[0];
    return { version: PUB_VER, published, needed: published !== PUB_VER };
  }
  async function launchPublication(auto) {
    const st = await publicationState();
    if (auto && !st.needed) return { ok: true, skipped: 'à jour', ...st };
    if (auto) {
      const prev = JSON.parse((await CFG.get('pub_launch').catch(() => null)) || 'null');
      if (prev && prev.version === PUB_VER && prev.auto) return { ok: true, skipped: 'déjà lancée pour ' + PUB_VER, ...st, launch: prev };
    }
    /* Un run indexation/publication déjà actif publiera à sa fin : ne pas doubler. */
    try {
      const runs = await indexRuns();
      const busy = runs.find((r) => (r.jobs || []).some((j) => /publication|index/i.test(j.name) && j.status !== 'completed'));
      if (busy) return { ok: false, busy: true, error: 'un workflow est déjà en cours, la publication suivra à sa fin', run: busy, ...st };
    } catch (e) { /* GitHub illisible : le dispatch ci-dessous dira l'erreur réelle */ }
    const launch = { version: PUB_VER, at: Date.now(), auto: !!auto };
    await CFG.put('pub_launch', JSON.stringify(launch)); /* avant le dispatch : deux onglets ne lancent pas deux fois */
    try { await dispatch('busdirect-publication'); }
    catch (e) { await CFG.delete('pub_launch').catch(() => {}); throw e; } /* échec : réessai possible à la prochaine ouverture */
    return { ok: true, launched: true, ...st, launch };
  }
  /* v426 (Chris) : arrêter la publication. On n'annule un run GitHub que si
     son SEUL job actif est « publication » (publication seule what=publication,
     ou indexation déjà terminée) : annuler le run ne peut alors toucher
     aucune indexation, aucun temps réel, aucune préparation d'adresses.
     Si la publication attend derrière une indexation en cours, on refuse et
     on le dit, au lieu d'arrêter l'indexation par erreur. Pas de force-cancel :
     l'annulation normale laisse le pas se terminer proprement. PUB_VER reste
     v425 : aucun format publié ne change, aucune republication forcée. */
  const PUB_ACTIVE = new Set(['queued', 'in_progress', 'waiting', 'requested', 'pending']);
  function publicationRunKind(run) {
    const jobs = run.jobs || [];
    const pub = jobs.find((j) => /^publication$/i.test(j.name || ''));
    if (!pub || !PUB_ACTIVE.has(pub.status)) return null;
    const others = jobs.filter((j) => j !== pub && PUB_ACTIVE.has(j.status));
    return { run, pub, others, stoppable: others.length === 0 };
  }
  async function stopPublication() {
    const kinds = (await indexRuns()).map(publicationRunKind).filter(Boolean);
    const targets = kinds.filter((k) => k.stoppable);
    const blocked = kinds.filter((k) => !k.stoppable)
      .map((k) => ({ id: k.run.id, url: k.run.url, others: k.others.map((j) => j.name) }));
    if (!targets.length)
      return { ok: false, cancelled: 0, blocked,
        error: blocked.length
          ? 'la publication suivra une indexation en cours : ce bouton ne l’arrête pas, pour ne pas arrêter l’indexation'
          : 'aucune publication GitHub en cours' };
    let cancelled = 0; const stopped = [], errors = [];
    for (const k of targets) {
      const r = await gh('/actions/runs/' + k.run.id + '/cancel', { method: 'POST' });
      if (r.ok || r.status === 202) { cancelled++; stopped.push({ id: k.run.id, url: k.run.url }); }
      else errors.push('run ' + k.run.id + ' : GitHub ' + r.status
        + (r.status === 403 ? ' : le jeton n’a pas la permission « Actions : Read and write »'
          : r.status === 409 ? ' : exécution déjà terminée' : ''));
    }
    /* Arrêt explicite : ne pas relancer en automatique à la prochaine ouverture
       de Sources (garde pub_launch), le bouton manuel reste libre. */
    if (cancelled && creds())
      await CFG.put('pub_launch', JSON.stringify({ version: PUB_VER, at: Date.now(), auto: true, stopped: true })).catch(() => {});
    const st = await publicationState().catch(() => ({}));
    return { ok: cancelled > 0, cancelled, stopped, blocked, error: errors.join(' · ') || null, ...st };
  }
  async function publish() {
    try { const m = await import('./publish.js'); await m.publishPub(env()); } catch (e) { console.warn('publication : ' + e.message); }
  }
  async function afterChange(kick) { await publish(); if (kick) kickIndex(); }
  async function indexRuns() {
    const out = [];
    for (const status of ['in_progress', 'queued', 'waiting', 'requested', 'pending']) {
      const r = await gh('/actions/runs?status=' + status + '&per_page=50');
      if (r.status === 401) throw new Error('GitHub 401 : le jeton est invalide ou expiré');
      if (r.status === 403 || r.status === 404) throw new Error('GitHub ' + r.status + ' : vérifie le dépôt (' + ghRepo() + ') et la permission « Actions : Read and write » du jeton');
      if (!r.ok) throw new Error('GitHub ' + r.status);
      for (const x of (await r.json()).workflow_runs || [])
        if (/busdirect-(index|rt)/.test(x.path || '') || /indexation GTFS|temps réel/.test(x.name || ''))
          out.push({ id: x.id, status: x.status, started: x.run_started_at || x.created_at, url: x.html_url, event: x.event, title: x.display_title || x.name || '' });
    }
    /* v446 : runs en cours/en attente seulement, aucun run terminé renvoyé. */
    out.sort((a, b) => String(b.started).localeCompare(String(a.started)));
    await Promise.all(out.slice(0, 8).map(async (run) => {
      try { const r = await gh('/actions/runs/' + run.id + '/jobs?per_page=20'); if (!r.ok) return;
        run.jobs = ((await r.json()).jobs || []).filter((jb) => ['queued', 'in_progress', 'waiting', 'requested', 'pending'].includes(jb.status)).map((jb) => { /* v446 : jobs actifs seulement */ const st = (jb.steps || []).find((s) => s.status === 'in_progress');
          return { name: jb.name, status: jb.status, conclusion: jb.conclusion, step: st ? st.name : '', started: jb.started_at, ended: jb.completed_at }; });
      } catch (e) {} }));
    return out;
  }

  // ---------- Lecture publique de secours (sans clés R2) ----------
  let startCache = null;
  async function startBundle() {
    if (startCache) return startCache;
    try { const r = await realFetch(PUBLIC_BASE + '/pub/start.json?cors=1', { cache: 'no-store' });
      if (r.ok) startCache = await r.json(); } catch (e) {}
    return startCache;
  }
  async function feedsPublic() {
    const b = await startBundle(), files = b?.files || {};
    const cfg = files['pub/feeds.json'] || [], search = new Map((files['pub/search.json'] || []).map((s) => [s.id, s]));
    return { indexer: 'github', rtPoll: null, lastRun: null, feeds: cfg.map((f) => ({
      id: f.id, name: f.name, country: f.country, kind: f.kind, license: f.license, attribution: f.attribution, source: f.url,
      needsKey: !!f.needsKey, hasKey: false, keyOk: null, keyAt: null, authInfo: f.authInfo || '',
      authType: f.authType || '', authName: f.authName || '', authPrefix: f.authPrefix ?? '',
      network: f.network, city: f.city, modes: f.modes, uploaded: !!f.uploaded, licenseUrl: f.licenseUrl,
      url: f.url, updated: search.get(f.id)?.at || null, stat: null, queued: false, size: null,
      rt: f.kind === 'rt' ? { poll: f.poll !== false, gap: +f.rtGap || 30 } : undefined })) };
  }
  async function feedsFull() {
    const [cfg, st, pend, rts, prog] = await Promise.all([getConfig(), getStatus(), CFG.get('pending'), CFG.get('rt_state'), CFG.get('progress').catch(() => null)]);
    const rtState = JSON.parse(rts || '{}'), pending = new Set(JSON.parse(pend || '[]')), sizes = {};
    let cursor; do { const l = await B.list({ prefix: 'gtfs/', cursor, limit: 1000 });
      l.objects.forEach((o) => (sizes[o.key.slice(5, -4)] = o.size)); cursor = l.truncated ? l.cursor : null; } while (cursor);
    const out = cfg.map((f) => ({
      id: f.id, name: f.name, country: f.country, kind: f.kind, license: f.license, attribution: f.attribution, source: f.url,
      needsKey: !!f.needsKey, hasKey: !!((f.auth && f.auth.value) || f.headers), keyOk: f.auth?.ok ?? null, keyAt: f.auth?.at || null,
      authInfo: f.authInfo || '', authType: f.auth?.type || f.authType || '', authName: f.auth?.name || f.authName || '', authPrefix: f.auth?.prefix ?? f.authPrefix ?? '',
      network: f.network, city: f.city, modes: f.modes, uploaded: !!f.uploaded, licenseUrl: f.licenseUrl,
      url: f.url, updated: st[f.id]?.updated || null, stat: st[f.id] || null, queued: pending.has(f.id),
      size: f.kind === 'static' ? sizes[f.id] || null : null,
      rt: f.kind === 'rt' ? { ...(rtState[f.id] || {}), hash: undefined, poll: f.poll !== false, gap: +f.rtGap || 30 } : undefined }));
    return { indexer: 'github', rtPoll: rtState._ || null, feeds: out, progress: JSON.parse(prog || 'null'), lastRun: JSON.parse((await CFG.get('lastRun')) || 'null') };
  }
  function withAuth(f, url, headers) {
    let u = url || f.url; const h = { 'User-Agent': 'BusDirect', ...(headers || {}) };
    if (f.headers) Object.assign(h, f.headers);
    if (f.auth?.value) {
      if (f.auth.type === 'query') u += (u.includes('?') ? '&' : '?') + encodeURIComponent(f.auth.name || 'apikey') + '=' + encodeURIComponent(f.auth.value);
      else h[f.auth.name || 'Authorization'] = (f.auth.prefix ?? '') + f.auth.value;
    }
    return [u, h];
  }
  async function gunzipJson(o) { const m = await import('./publish.js'); return m.gunzipJson(o); }

  // ---------- Routes (mêmes réponses que l'ancien Worker) ----------
  async function route(req, url) {
    const p = url.pathname, method = req.method;
    const body = async () => req.clone().json().catch(() => ({}));
    if (p === '/public') return json({ base: PUBLIC_BASE });
    if (p === '/feeds' && method === 'GET') return json(creds() ? await feedsFull() : await feedsPublic());
    if (p === '/search') {
      const b = await startBundle(); return json(b?.files?.['pub/search.json'] || []);
    }
    if (p.startsWith('/search/')) {
      const id = decodeURIComponent(p.slice(8)).replace(/\.json$/, '');
      const r = await realFetch(PUBLIC_BASE + '/idx/' + encodeURIComponent(id) + '/search.json?cors=1');
      if (!r.ok) return err('introuvable', 404);
      /* v415 : fichier en Brotli 11 (ancien gzip/clair aussi) : décodé avant renvoi,
         sinon le navigateur recevrait des octets compressés sans en-tête d'encodage */
      const j = await gunzipJson({ arrayBuffer: () => r.arrayBuffer(), httpMetadata: { contentEncoding: r.headers.get('content-encoding') || '' } }).catch(() => null);
      return j ? json(j) : err('illisible', 502);
    }
    if (p === '/pubcfg') {
      const cfg = creds() ? (await getConfig()).map(({ auth, headers, ...f }) => f)
        : (await startBundle())?.files?.['pub/feeds.json'] || [];
      return json(cfg);
    }
    if (p === '/engines' && method === 'GET') {
      const out = [], cfg = creds() ? await getConfig() : ((await startBundle())?.files?.['pub/feeds.json'] || []);
      const b = await startBundle();
      for (const f of cfg.filter((x) => x.kind === 'static')) {
        let m = b?.files?.['idx/' + f.id + '/meta.json'] || null;
        if (!m && creds()) { const o = await B.get('idx/' + f.id + '/meta.json').catch(() => null); if (o) m = await o.json().catch(() => null); }
        if (!m || !m.rt) continue;
        const days = Object.keys(m.rt).map(Number).sort(), last = m.rtHist && m.rtHist.at(-1);
        out.push({ kind: 'gtfs', id: f.id, name: f.name || f.id, at: m.rtAt || m.built, how: last?.how,
          d0: days[0], d1: days.at(-1), b: last?.b || 0, deploys: (m.rtHist || []).length || 1, hist: m.rtHist || [],
          prev: Object.keys(m.rtPrev || {}).length > 0 });
      }
      const ix = b?.files?.['geo/index.json'] || { countries: {} };
      for (const cc of Object.keys(ix.countries || {})) {
        const m = b?.files?.['geo/' + cc + '/manifest.json']; if (!m || !m.engine) continue;
        out.push({ kind: 'geo', id: cc, name: cc, at: m.engine.at || m.at, how: m.engine.how, b: m.engine.b, n: m.engine.n,
          deploys: (m.engine.hist || []).length || 1, hist: m.engine.hist || [] });
      }
      out.sort((a, c) => (a.kind > c.kind) - (a.kind < c.kind) || String(a.name).localeCompare(String(c.name)));
      return json({ engines: out });
    }
    if (p === '/geo' && method === 'GET') {
      if (!creds()) { const b = await startBundle();
        return json({ europeColors: false, auto: 7, countries: null, types: {}, feedCountries: [],
          status: null, index: b?.files?.['geo/index.json'] || { countries: {} } }); }
      const [c, st, ixo] = await Promise.all([CFG.get('geo'), readGeoStatus(), B.get('geo/index.json').catch(() => null)]); /* v505 */
      const cfg = JSON.parse(c || '{}');
      const feedCC = [...new Set((await getConfig()).map((f) => String(f.country || '').toUpperCase()).filter(Boolean))];
      return json({ europeColors: !!cfg.europeColors, auto: cfg.auto ?? 7, countries: cfg.countries || null,
        types: cfg.types || {}, remove: cfg.remove || {}, feedCountries: feedCC, status: st,
        index: ixo ? await gunzipJson(ixo).catch(() => ({ countries: {} })) : { countries: {} } });
    }
    if (p === '/geo' && method === 'PUT') {
      const b = await body(), prevCfg = JSON.parse((await CFG.get('geo')) || '{}');
      if (b.europeColors != null && !b.countries) { /* v437 : un seul réglage couleurs Europe, types.EU et pays EU synchronisés */
        const types = { ...(prevCfg.types || {}) }, euT = new Set(types.EU || (prevCfg.europeColors ? ['colors'] : []));
        b.europeColors ? euT.add('colors') : euT.delete('colors'); types.EU = [...euT];
        let countries = prevCfg.countries || null;
        if (Array.isArray(countries)) { countries = b.europeColors ? [...new Set([...countries, 'EU'])] : (euT.size ? countries : countries.filter((c) => c !== 'EU')); }
        await CFG.put('geo', JSON.stringify({ ...prevCfg, europeColors: !!b.europeColors, types, countries })); return json({ ok: true, europeColors: !!b.europeColors }); }
      if (b.auto != null && !b.countries) { const a = +b.auto; if (![0, 7, 30, 90].includes(a)) return err('fréquence invalide');
        await CFG.put('geo', JSON.stringify({ ...prevCfg, auto: a })); return json({ ok: true, auto: a }); }
      const countries = [...new Set((b.countries || []).map((c) => String(c).toUpperCase()).filter((c) => /^[A-Z]{2}$/.test(c)))];
      const types = {}; for (const [c, t] of Object.entries(b.types || {})) if (/^[A-Z]{2}$/.test(c))
        types[c] = (t || []).filter((x) => ['places', 'addr', 'poi', 'stops', 'colors', 'shapes', 'pfaedle', 'walk', 'near'].includes(x));
      const remove = {}; for (const [c, t] of Object.entries(b.remove || prevCfg.remove || {})) if (/^[A-Z]{2}$/.test(c))
        remove[c] = (t || []).filter((x) => ['places','addr','poi','stops','colors','shapes','pfaedle','walk','near'].includes(x) && !(types[c] || []).includes(x)); /* v437 : décochage explicite de tout type, pas seulement pfaedle */
      const europeColors = countries.includes('EU') && (types.EU || []).includes('colors'); /* v437 : types.EU fait foi */
      await CFG.put('geo', JSON.stringify({ ...prevCfg, countries, types, remove, europeColors }));
      return json({ ok: true, countries, types, remove, europeColors });
    }
    if (p === '/geo/run' && method === 'POST') {
      const b = await body();
      const st = await readGeoStatus(), ln = JSON.parse((await CFG.get('geo_launch')) || 'null'), now = Date.now(); /* v505 */
      const alive = st && st.running && now - Date.parse(st.beat || 0) < 15 * 60e3;
      const pending = ln && now - ln.at < 10 * 60e3 && !(st && Date.parse(st.beat || 0) > ln.at);
      if ((alive || pending) && !b.force) {
        const who = alive ? (st.current || (st.list || []).join(', ') || 'un pays') : ((ln.only || []).join(', ') || 'tous les pays cochés');
        return json({ error: 'préparation déjà ' + (alive ? 'en cours' : 'demandée') + ' (' + who + ') : attends qu’elle se termine ou arrête-la', busy: true }, 409);
      }
      await CFG.put('geo_launch', JSON.stringify({ at: Date.now(), only: Array.isArray(b.only) ? b.only.map((x) => String(x).toUpperCase()) : null, force: !!b.forceUpdate })); /* v466 */
      await CFG.put('geo_stop', 'false');
      await CFG.put('geo_job', JSON.stringify({ ...(Array.isArray(b.only) ? { only: b.only.map((x) => String(x).toUpperCase()) } : {}), ...(b.forceUpdate ? { force: true } : {}) })); /* v466 : forceUpdate distinct de b.force (contournement busy), lu par geo.mjs */
      try { await dispatch('busdirect-geo'); return json({ ok: true, status: 204 }); }
      catch (e) { return err(e.message, 502); }
    }
    if (p === '/geo/stop' && method === 'POST') {
      await CFG.put('geo_stop', 'true'); await CFG.delete('geo_launch').catch(() => {}); return json({ ok: true });
    }
    if (p === '/storage') {
      if (!creds()) return err('Configure le compte R2 et ses clés dans les réglages pour mesurer l’espace.');
      const cached = await B.get('cfg/storage_cache').catch(() => null);
      const c = cached ? await cached.json().catch(() => null) : null;
      if (c && !url.searchParams.has('fresh') && Date.now() - c.at < 15 * 60e3) return json(c);
      const by = { gtfs: 0, index: 0, geo: 0, rt: 0, config: 0, pub: 0, autre: 0 }, per = {}, perN = {}, oF = {}, detail = {}; /* v437 : pub/ détaillé, « Autre » par préfixe */
      let total = 0, count = 0, cursor;
      do { const l = await B.list({ limit: 1000, cursor }); cursor = l.truncated ? l.cursor : null;
      for (const o of l.objects) {
        total += o.size; count++;
        const k = o.key, id = k.startsWith('gtfs/') ? k.slice(5).replace(/\.zip$/, '') : k.startsWith('idx/') ? k.split('/')[1] : null;
        by[k.startsWith('gtfs/') ? 'gtfs' : k.startsWith('idx/') ? 'index' : k.startsWith('geo/') ? 'geo' : k.startsWith('rt/') ? 'rt' : k.startsWith('cfg/') ? 'config' : k.startsWith('pub/') ? 'pub' : 'autre'] += o.size;
        const dk = /^pub\/country\/[A-Z]{2}-regions\.bin$/.test(k) ? 'pub/country (bundle régions réunies)' : /^pub\/country\/[A-Z]{2}-common\.bin$/.test(k) ? 'pub/country (commun pays)' : k.startsWith('pub/region/') ? 'pub/region (groupés régions)' : k.startsWith('pub/country/') ? 'pub/country (listes pays)' : k === 'pub/stops.json' ? 'pub/stops (recherche arrêts)' : k.startsWith('pub/') ? 'pub/ (listes sources)' : k.split('/')[0] + '/'; /* v455 détail exact */
        if (dk.startsWith('pub/') || !['gtfs/','idx/','geo/','rt/','cfg/'].includes(dk)) { const d = detail[dk] ||= { b: 0, n: 0 }; d.b += o.size; d.n++; }
        if (id) per[id] = (per[id] || 0) + o.size;
        if (k.startsWith('idx/')) { perN[id] = (perN[id] || 0) + 1; const m = /^idx\/[^/]+\/o\/([^/]+)\.json$/.exec(k); if (m) (oF[id] ||= []).push([m[1].replace(/[~@].*$/, ''), o.size]); }
      } } while (cursor);
      const split = {};
      for (const id of Object.keys(per)) { if (!oF[id]) continue;
        let m = null; try { const mo = await B.get('idx/' + id + '/meta.json'); m = mo ? await mo.json() : null; } catch (e) {}
        const H = (v) => (v == null ? [] : typeof v === 'string' ? [v] : Object.values(v));
        /* v500 : moteur actuel = rt + rtBase + clés rtPacks + h (tracés sh et autres
           fichiers référencés) ; sans h, les tracés actuels étaient comptés
           « anciens plus utilisés » et le bouton les supprimait. */
        const cur = new Set([...(m ? Object.values(m.rt || {}).flatMap(H) : []), ...(m && m.rtBase ? [m.rtBase] : []),
          ...Object.keys(m?.rtPacks || {}),
          ...Object.values(m?.rtPacks || {}).flatMap((P) => (P.one || []).map((o) => o.h)),
          ...Object.values(m?.h || {}).flatMap((kind) => H(kind))].map((x) => String(x).replace(/[~@].*$/, '')));
        const prv = new Set((m ? Object.values(m.rtPrev || {}).flatMap(H) : []).map((x) => String(x).replace(/[~@].*$/, '')));
        const d = { cur: 0, curN: 0, prev: 0, prevN: 0, old: 0, oldN: 0, other: 0 }; let oT = 0;
        for (const [h, sz] of oF[id]) { oT += sz; if (cur.has(h)) { d.cur += sz; d.curN++; } else if (prv.has(h)) { d.prev += sz; d.prevN++; } else { d.old += sz; d.oldN++; } }
        d.other = Math.max(0, per[id] - oT); split[id] = d;
      }
      const out = { total, count, by, detail, per, perN, split, partial: false, free: 10e9, available: Math.max(0, 10e9 - total), at: Date.now() };
      await B.put('cfg/storage_cache', JSON.stringify(out)).catch(() => {});
      return json(out);
    }

  /* v439 (Chris : « Nettoyage complet de tout ce qui est désélectionné ») :
     aperçu chiffré puis suppression, seulement sur son action confirmée.
     Désélectionné = pays Adresses & lieux décoché, type pfaedle/couleurs Europe
     décoché, groupés orphelins, ancien groupé pays entier et, depuis v440,
     anciens groupés régions (format d'avant v439, commun dupliqué dans chaque
     région) même pour un pays coché, seulement si le nouveau commun pays est
     publié : la publication qui suit les recrée en geo seul. Domaine Adresses & lieux seulement : aucun GTFS/index/temps réel touché. Pays/types cochés gardés.
     Les types à l'intérieur du moteur geo d'un pays coché (lieux, adresses,
     POI, tracés, marche) n'ont pas de fichier propre : ils partent par
     « Mettre à jour » du pays, pas par ce bouton. */
  async function cleanDeselected(dry) {
    const cfg = await getConfig(), geoCfg = JSON.parse((await CFG.get('geo')) || '{}');
    const sel = new Set((geoCfg.countries || []).map((c) => String(c).toUpperCase()));
    const types = geoCfg.types || {};
    const feedCcs = new Set(cfg.map((f) => String(f.country || '').toUpperCase()).filter((c) => /^[A-Z]{2}$/.test(c)));
    const installed = new Set(cfg.map((f) => f.id));
    let geoIndex = null;
    try { const o = await B.get('geo/index.json'); if (o) { const m = await import('./publish.js'); geoIndex = await m.gunzipJson(o).catch(() => null); } } catch {}
    if (!geoIndex?.countries) throw new Error('index Adresses & lieux illisible : rien supprimé');
    const regsOf = (cc) => new Set(geoIndex.countries[cc]?.regs || []);
    const cats = {}, doomed = [], commonCcs = new Set(), regionCand = []; /* v440 */
    const add = (cat, o) => { doomed.push(o.key); const c = cats[cat] ||= { n: 0, bytes: 0 }; c.n++; c.bytes += o.size || 0; };
    let cursor;
    do { const l = await B.list({ limit: 1000, cursor }); cursor = l.truncated ? l.cursor : null;
      for (const o of l.objects) { const k = o.key; let m;
        if ((m = /^geo\/([A-Z]{2})\//.exec(k))) { const cc = m[1];
          if (cc === 'EU') { if (!sel.has('EU') || !(types.EU || []).includes('colors')) { if (k === 'geo/EU/colors.json' || !sel.has('EU')) add('Couleurs / données Europe désélectionnées', o); } }
          else if (!sel.has(cc)) add('Adresses & lieux des pays décochés', o);
          else if (k.startsWith(`geo/${cc}/pfaedle/`) && !(types[cc] || []).includes('pfaedle')) add('Tracés pfaedle décochés', o);
        } else if ((m = /^pub\/region\/([A-Z]{2})_(-?\d+_-?\d+)\.bin$/.exec(k))) {
          if (!sel.has(m[1]) || !regsOf(m[1]).has(m[2])) add('Groupés régions désélectionnés / orphelins', o);
          else regionCand.push([m[1], o]); /* v440 : pays coché, ancien format à vérifier par en-tête */
        } else if ((m = /^pub\/country\/([A-Z]{2})(-common|-regions)?\.(bin|json)$/.exec(k))) { /* v455 bundle gardé si pays coché */
          if (m[2] === '-common' && m[3] === 'bin') commonCcs.add(m[1]); /* v440 : nouveau format publié pour ce pays */
          if (m[3] === 'bin' && !m[2]) add('Anciens groupés pays entiers (format v439)', o);
          else if (!feedCcs.has(m[1]) && !sel.has(m[1])) add('Groupés pays désélectionnés', o);
        } } } while (cursor);
    /* v440 (Chris : « supprime vieux groupés Europe avec bouton Nettoyage ») :
       un groupé région d'un pays coché n'était jamais proposé, même resté à
       l'ancien format (commun dupliqué, ~1,9 Mo par région CH). Détection par
       l'en-tête du fichier (4 octets + JSON des sections, lu en Range) : ancien
       format = sections du commun embarquées (pub/country/<cc>.json, horaires
       idx/…#, index pfaedle, couleurs du pays). Nouveau format = moteur geo de
       la région + pack pfaedle + couleurs voisines seulement. Suppression
       seulement si pub/country/<cc>-common.bin existe (nouveau format publié) ;
       la publication lancée ensuite recrée la région en geo seul, la signature
       par pays ne la saute pas puisque la région manque. En-tête illisible =
       gardé, jamais supprimé à l'aveugle. */
    { const cand = regionCand.filter(([cc]) => commonCcs.has(cc)); let nx = 0;
      await Promise.all([...Array(Math.min(16, cand.length || 1))].map(async () => { while (nx < cand.length) { const [cc, o] = cand[nx++];
        try { const h = await B.get(o.key, { range: { offset: 0, length: 262144 } }); if (!h) continue;
          const b = new Uint8Array(await h.arrayBuffer()); if (b.length < 5) continue;
          const hl = new DataView(b.buffer, b.byteOffset).getUint32(0);
          if (hl > 262140 || 4 + hl > b.length) continue;
          const secs = Object.keys(JSON.parse(new TextDecoder().decode(b.subarray(4, 4 + hl))).sections || {});
          if (secs.some((k) => k.startsWith('idx/') || k.startsWith('pub/country/') || k.includes('/shapes-index.') || k === `geo/EU/colors-${cc}.json.br` || k === `geo/EU/colors-${cc}.json.gz`))
            add('Anciens groupés régions (ancien format, commun publié)', o);
        } catch {} } })); }
    const bytes = doomed.length ? Object.values(cats).reduce((a, c) => a + c.bytes, 0) : 0;
    if (dry) return { dry: true, deleted: doomed.length, bytes, cats,
      kept: { geo: [...sel], feeds: [...feedCcs] } };
    if (doomed.length) await B.delete(doomed);
    /* v441 : relecture après suppression, le journal dit ce qui reste vraiment */
    let remaining = [];
    if (doomed.length) { const want = new Set(doomed); let cur2;
      do { const l = await B.list({ limit: 1000, cursor: cur2 }); cur2 = l.truncated ? l.cursor : null;
        for (const o of l.objects) if (want.has(o.key)) remaining.push(o.key); } while (cur2);
      if (remaining.length) throw new Error(remaining.length + ' fichier(s) encore sur R2 après suppression : ' + remaining.slice(0, 3).join(', ')); }
    /* index geo aligné sur la sélection, sinon la publication recréerait les groupés retirés */
    let idxChanged = false;
    for (const cc of Object.keys(geoIndex.countries)) {
      if (cc === 'EU') { if (!sel.has('EU')) { delete geoIndex.countries.EU; idxChanged = true; }
        else if (!(types.EU || []).includes('colors') && (geoIndex.countries.EU.types || []).includes('colors')) {
          geoIndex.countries.EU.types = geoIndex.countries.EU.types.filter((t) => t !== 'colors'); geoIndex.countries.EU.colors = 0; idxChanged = true; } }
      else if (!sel.has(cc)) { delete geoIndex.countries[cc]; idxChanged = true; }
      else if (!(types[cc] || []).includes('pfaedle') && (geoIndex.countries[cc].types || []).includes('pfaedle')) {
        geoIndex.countries[cc].types = geoIndex.countries[cc].types.filter((t) => t !== 'pfaedle'); idxChanged = true; } }
    if (idxChanged) await B.put('geo/index.json', JSON.stringify(geoIndex), { httpMetadata: { contentType: 'application/json' } });
    await B.delete('cfg/storage_cache').catch(() => {});
    let publication = null;
    try { await dispatch('busdirect-publication'); publication = 'lancée'; } catch (e) { publication = e.message; }
    return { deleted: doomed.length, bytes, cats, publication, verified: true, remaining: 0 }; /* v441 */
  }
    if (p === '/storage/clean-deselected') { /* v439 */
      try { return json(await cleanDeselected(method !== 'POST')); } catch (e) { return err(e.message, 502); }
    }
    if (p === '/storage/clean' && method === 'POST') {
      const H = (v) => (v == null ? [] : typeof v === 'string' ? [v] : Object.values(v)), F = (h) => String(h).split('@')[0].replace(/~.*$/, '');
      let n = 0, bytes = 0; const remaining = [];
      for (const f of (await getConfig()).filter((x) => x.kind === 'static')) {
        const mo = await B.get('idx/' + f.id + '/meta.json').catch(() => null); if (!mo) continue;
        const m = await mo.json().catch(() => null); if (!m) continue;
        /* v500 : garder tout ce que le meta actuel référence, tracés h.sh compris
           (avant : comptés anciens et supprimés par ce bouton). Seuls les fichiers
           non référencés et l'ancien moteur d'étalement rtPrev partent. */
        const cur = new Set([...Object.values(m.rt || {}).flatMap(H), ...(m.rtBase ? [m.rtBase] : []),
          ...Object.keys(m.rtPacks || {}),
          ...Object.values(m.rtPacks || {}).flatMap((P) => (P.one || []).map((o) => o.h)),
          ...Object.values(m.h || {}).flatMap((kind) => H(kind))].map(F)), del = [];
        let cursor; do { const l = await B.list({ prefix: 'idx/' + f.id + '/o/', cursor, limit: 1000 });
          for (const o of l.objects) { const h = F(o.key.slice(('idx/' + f.id + '/o/').length).replace(/\.json$/, ''));
            if (!cur.has(h)) { del.push(o.key); bytes += o.size; } }
          cursor = l.truncated ? l.cursor : null; } while (cursor);
        if (del.length) await B.delete(del);
        /* v500 : suppression vérifiée par relecture du préfixe, jamais annoncée
           sur la seule réponse DELETE. */
        if (del.length) { const want = new Set(del); let c2;
          do { const l = await B.list({ prefix: 'idx/' + f.id + '/o/', cursor: c2, limit: 1000 });
            for (const o of l.objects) if (want.has(o.key)) remaining.push(o.key);
            c2 = l.truncated ? l.cursor : null; } while (c2); }
        n += del.length;
        if ((m.rtPrev && Object.keys(m.rtPrev).length) || (m.rtPacks && Object.keys(m.rtPacks).some((k) => !cur.has(k)))) {
          m.rtPrev = {}; if (m.rtPacks) for (const k of Object.keys(m.rtPacks)) if (!cur.has(k)) delete m.rtPacks[k];
          await B.put('idx/' + f.id + '/meta.json', JSON.stringify(m), { httpMetadata: { contentType: 'application/json' } });
        }
      }
      await B.delete('cfg/storage_cache').catch(() => {});
      if (remaining.length) return err(remaining.length + ' fichier(s) encore sur R2 après suppression : ' + remaining.slice(0, 3).join(', '), 502);
      /* v500 : publication lancée sans bloquer la réponse (avant : publication
         navigateur complète avant le retour, bouton figé sur « Suppression… »). */
      let publication = null;
      try { await dispatch('busdirect-publication'); publication = 'lancée'; }
      catch (e) { publish(); publication = 'navigateur'; }
      return json({ ok: true, deleted: n, bytes, verified: true, remaining: 0, publication });
    }
    if (p === '/storage/purge-json' && method === 'POST') {
      await sweepGtfs().catch(() => 0);
      await CFG.put('purge', String(Date.now())); kickIndex();
      return json({ ok: true, deleted: 0, done: true, github: true, message: 'Suppression confiée à GitHub Actions (quelques minutes).' });
    }
    if (p === '/usage' && method === 'GET') {
      // L'API Cloudflare refuse les appels depuis un navigateur (CORS) : la régénération
      // se fait par le job « consommation » du workflow d'indexation, uniquement à la demande.
      if (url.searchParams.has('fresh')) { /* v527 : lancement seul, aucune lecture R2 */
        try { await dispatch('busdirect-usage'); return json({ dispatched: true }); }
        catch (e) { return err(e.message, 502); } }
      if (!url.searchParams.has('poll')) dispatch('busdirect-usage').catch(() => {}); // publication sur demande, rien entre les consultations
      try { const r = await realFetch(PUBLIC_BASE + '/pub/usage.json?cors=1', { cache: 'no-store' });
        if (r.ok) return json(await r.json()); } catch (e) {}
      return json({ needCfg: true, account: LS('cfacc'), hasToken: !!LS('cftok') });
    }
    if (p === '/usage/cfg' && method === 'PUT') {
      const b = await body(), cur = JSON.parse((await CFG.get('cf_usage').catch(() => null)) || '{}');
      if (b.account != null) cur.account = String(b.account).trim();
      if (b.token) cur.token = String(b.token).trim();
      await CFG.put('cf_usage', JSON.stringify(cur)); await CFG.put('usage_cache', '');
      dispatch('busdirect-usage').catch(() => {});
      return json({ ok: true, account: cur.account, hasToken: !!cur.token });
    }
    if (p === '/settings') {
      if (method === 'GET') return json(creds() ? await getSettings() : { updateHours: 24, rtDays: 7, rtBlock: 1, rtSpread: 1 });
      if (method === 'PUT') {
        const b = await body(), cur = await getSettings(), was = (cur.rtDays ?? 7) + ':' + (cur.rtBlock || 1), prevRtMode = cur.rtMode === 'github' ? 'github' : 'worker';
        if (b.updateHours != null) { const h = +b.updateHours; if (!(h >= 0 && h <= 24 * 90)) return err('fréquence invalide'); cur.updateHours = h; }
        if (b.rtSpread != null) { const x = +b.rtSpread; if (!(x >= 1 && x <= 14)) return err('étalement invalide'); cur.rtSpread = Math.round(x); }
        if (b.rtBlock != null) { const x = +b.rtBlock; if (!(x >= 1 && x <= 402)) return err('fréquence du moteur invalide'); cur.rtBlock = Math.round(x); }
        if (b.rtDays != null) { const x = +b.rtDays; if (!(x === 0 || (x >= 1 && x <= 400))) return err('nombre de jours invalide'); cur.rtDays = Math.round(x); }
        let rtSet = 0;
        if (b.rtMode != null) { if (!['worker','github'].includes(b.rtMode)) return err('mode temps réel invalide'); cur.rtMode = b.rtMode; const cfg = await getConfig(); for (const f of cfg) if (f.kind === 'rt') { f.rtMode = b.rtMode; rtSet++; } await CFG.put('feeds', JSON.stringify(cfg)); }
        let mapChanged = false;
        if (b.showMapBtn != null) { mapChanged = (cur.showMapBtn !== false) !== !!b.showMapBtn; cur.showMapBtn = !!b.showMapBtn; }
        if (b.rtGapAll != null) { const g = Math.round(+b.rtGapAll); if (!(g >= 10 && g <= 86400)) return err('rafraîchissement entre 10 s et 24 h'); cur.rtGapAll = g;
          const cfg = await getConfig(); for (const f of cfg) if (f.kind === 'rt') { f.rtGap = g; rtSet++; } await CFG.put('feeds', JSON.stringify(cfg)); }
        await CFG.put('settings', JSON.stringify(cur));
        let requeued = 0;
        if ((cur.rtDays ?? 7) + ':' + (cur.rtBlock || 1) !== was) {
          const ids = (await getConfig()).filter((f) => f.kind === 'static').map((f) => f.id);
          if (ids.length) { await queue(ids); requeued = ids.length; kickIndex(); }
        }
        if (rtSet) await publish();
        let mapKick = null;
        if (mapChanged) { try { await dispatch('busdirect-publication'); mapKick = 'lancé'; } catch (e) { mapKick = e.message; } } /* v343 : la case Carte lance le workflow publication (Chris) */
        let rtKick = null; // bascule vers GitHub : lancer la boucle tout de suite, sans attendre le passage horaire
        if (b.rtMode === 'github' && prevRtMode !== 'github') { try { await dispatch('busdirect-rt'); rtKick = 'lancé'; } catch (e) { rtKick = e.message; } }
        return json({ ok: true, requeued, rtSet, rtKick, mapKick, ...cur });
      }
    }
    if (p.startsWith('/upload/') && method === 'PUT') {
      const id = decodeURIComponent(p.slice(8)).replace(/[^\w-]/g, '_').slice(0, 90);
      const blob = await req.blob();
      if (!blob.size) return err('fichier vide');
      const sig = new Uint8Array(await blob.slice(0, 4).arrayBuffer());
      if (sig[0] !== 0x50 || sig[1] !== 0x4b) return err('ce fichier n’est pas un zip');
      const q = url.searchParams;
      await B.put('gtfs/' + id + '.zip', blob, { httpMetadata: { contentType: 'application/zip' } });
      const feed = { id, kind: 'static', uploaded: true, url: 'r2://gtfs/' + id + '.zip', name: q.get('name') || id,
        country: (q.get('country') || '').toUpperCase(), city: q.get('city') || '', network: q.get('network') || '',
        license: q.get('license') || '', attribution: q.get('attribution') || q.get('network') || q.get('name') || '' };
      const cfg = (await getConfig()).filter((f) => f.id !== id); cfg.push(feed);
      await CFG.put('feeds', JSON.stringify(cfg));
      await CFG.put('meta:' + id, JSON.stringify({ updated: new Date().toISOString() }));
      await setStatus(id, null); await queue([id]); await afterChange(true);
      return json({ ok: true, id, size: blob.size });
    }
    if (p === '/publication' && method === 'GET') {
      if (!creds()) return json({ version: PUB_VER, published: null, needed: null, error: 'clés R2 non configurées' });
      return json(await publicationState());
    }
    if (p === '/publication' && method === 'POST') {
      const b = await body();
      try { const r = await launchPublication(!!b.auto); return json(r, r.busy ? 409 : 200); }
      catch (e) { return err(e.message, 502); }
    }
    if (p === '/publication/stop' && method === 'POST') { /* v426 */
      try { const r = await stopPublication(); return json(r, r.cancelled ? 200 : 409); }
      catch (e) { return err(e.message, 502); }
    }
    if (p === '/github' && method === 'GET') {
      if (!ghTok()) return json({ configured: false, runs: [] });
      try { return json({ configured: true, runs: await indexRuns(), stop: creds() ? (+((await CFG.get('stop')) || 0) || null) : null }); }
      catch (e) { return json({ configured: true, runs: [], error: e.message }); }
    }
    if (p === '/github/stop' && method === 'POST') {
      if (creds()) await CFG.put('stop', String(Date.now()));
      let cancelled = 0, error = null;
      try {
        const runs = await indexRuns();
        for (const run of runs) {
          let r = await gh('/actions/runs/' + run.id + '/cancel', { method: 'POST' });
          if (!(r.ok || r.status === 202)) r = await gh('/actions/runs/' + run.id + '/force-cancel', { method: 'POST' });
          if (r.ok || r.status === 202) cancelled++;
          else error = 'GitHub ' + r.status + (r.status === 403 ? ' : le jeton n’a pas la permission « Actions : Read and write »' : r.status === 409 ? ' : exécution déjà terminée' : '');
        }
        if (!runs.length) error = 'aucune exécution GitHub en cours';
      } catch (e) { error = e.message; }
      if (creds()) {
        const st = await getStatus(), pend = JSON.parse((await CFG.get('pending')) || '[]');
        for (const [id, s] of Object.entries(st)) if (s.running) { delete st[id]; pend.unshift(id); }
        await CFG.put('status', JSON.stringify(st)); await CFG.put('pending', JSON.stringify([...new Set(pend)]));
        await CFG.put('lock', '0');
      }
      return json({ ok: true, cancelled, error });
    }
    if (p === '/size') {
      const t = url.searchParams.get('url') || '';
      if (!/^https?:\/\//.test(t)) return err('url');
      try {
        let r = await realFetch(t, { method: 'HEAD', redirect: 'follow' });
        let size = +r.headers.get('content-length') || null;
        if (!size || !r.ok) {
          r = await realFetch(t, { redirect: 'follow', headers: { Range: 'bytes=0-0' } });
          const cr = r.headers.get('content-range');
          size = cr ? +cr.split('/')[1] || null : (r.status === 200 ? +r.headers.get('content-length') || null : null);
          try { await r.body?.cancel(); } catch (e) {}
        }
        return json({ size, status: r.status, lastModified: r.headers.get('last-modified') || null, etag: r.headers.get('etag') || null });
      } catch (e) { return json({ size: null, error: e.message }); }
    }
    if (p === '/zipls') {
      const t = url.searchParams.get('url') || '';
      if (!/^https?:\/\//.test(t)) return err('url');
      try {
        const r = await realFetch(t, { redirect: 'follow', headers: { Range: 'bytes=-66000' } });
        if (r.status !== 206) { try { await r.body?.cancel(); } catch (e) {}
          return json({ shapes: null, why: 'range', total: +r.headers.get('content-length') || null }); }
        const total = +(r.headers.get('content-range') || '').split('/')[1] || 0;
        const tail = new Uint8Array(await r.arrayBuffer());
        let e = -1; for (let i = tail.length - 22; i >= 0; i--)
          if (tail[i] === 0x50 && tail[i + 1] === 0x4b && tail[i + 2] === 5 && tail[i + 3] === 6) { e = i; break; }
        if (e < 0) return json({ shapes: null, why: 'zip' });
        const dv = new DataView(tail.buffer, tail.byteOffset);
        const cdSize = dv.getUint32(e + 12, true), cdOff = dv.getUint32(e + 16, true), tailStart = total - tail.length;
        if (cdOff === 0xffffffff || cdSize === 0xffffffff) return json({ shapes: null, why: 'zip64' });
        let cd;
        if (cdOff >= tailStart) cd = tail.subarray(cdOff - tailStart, cdOff - tailStart + cdSize);
        else { if (cdSize > 4e6) return json({ shapes: null, why: 'cd' });
          const r2 = await realFetch(t, { redirect: 'follow', headers: { Range: 'bytes=' + cdOff + '-' + (cdOff + cdSize - 1) } });
          cd = new Uint8Array(await r2.arrayBuffer()); }
        const v = new DataView(cd.buffer, cd.byteOffset, cd.byteLength), names = [], td = new TextDecoder();
        for (let o = 0; o + 46 <= cd.length && v.getUint32(o, true) === 0x02014b50;) {
          const n = v.getUint16(o + 28, true), x = v.getUint16(o + 30, true), c = v.getUint16(o + 32, true);
          names.push(td.decode(cd.subarray(o + 46, o + 46 + n)).split('/').pop().toLowerCase()); o += 46 + n + x + c;
        }
        return json({ shapes: names.includes('shapes.txt'), total, files: names.length });
      } catch (e) { return json({ shapes: null, why: e.message }); }
    }
    if (p === '/catalog') {
      const t = url.searchParams.get('u') || '';
      let h; try { h = new URL(t).hostname; } catch (e) { return err('url'); }
      if (!['storage.googleapis.com', 'transit.land', 'api.github.com', 'raw.githubusercontent.com', 'gtfs.zone', 'files.mobilitydatabase.org', 'opendata.swiss', 'transport.data.gouv.fr', 'data.public-transport.earth', 'data.europa.eu', 'api.transitous.org' /* v338 : catalogue Transitous Europe, pas de CORS côté Transitous, lecture via le Worker */].some((x) => h === x || h.endsWith('.' + x))) return err('hôte refusé', 403);
      const up = await realFetch(t);
      return new Response(await up.arrayBuffer(), { status: up.status,
        headers: { 'Content-Type': up.headers.get('content-type') || 'text/plain' } });
    }
    if (p === '/proxy') {
      const target = url.searchParams.get('url');
      if (!target || !/^https:\/\//.test(target)) return err('url');
      const kf = creds() ? (await getConfig()).find((f) => f.url === target) : null;
      const [pu, ph] = kf ? withAuth(kf) : [target, {}];
      const up = await realFetch(pu, { headers: ph });
      const name = (url.searchParams.get('name') || 'gtfs').replace(/[^\w-]/g, '');
      return new Response(await up.arrayBuffer(), { status: up.status,
        headers: { 'Content-Type': 'application/zip', 'Content-Disposition': 'attachment; filename="' + name + '.zip"' } });
    }
    if (p === '/config' && method === 'PUT') {
      const feeds = await body();
      if (!Array.isArray(feeds)) return err('tableau attendu');
      await CFG.put('feeds', JSON.stringify(feeds)); await publish();
      return json({ ok: true, count: feeds.length });
    }
    if (p === '/probe' && method === 'POST') {
      const b = await body();
      const test = async (u) => { try {
          const r = await realFetch(u, { headers: { Range: 'bytes=0-3' }, redirect: 'follow' });
          const ok = r.ok || r.status === 206; let zip = false;
          if (ok) { const x = new Uint8Array(await r.arrayBuffer()).slice(0, 4); zip = x[0] === 0x50 && x[1] === 0x4b; }
          else try { await r.body?.cancel(); } catch (e) {}
          return { url: u, ok: ok && (zip || /zip|octet/.test(r.headers.get('content-type') || '')), status: r.status, zip, finalUrl: r.url };
        } catch (e) { return { url: u, ok: false, error: e.message }; } };
      if (Array.isArray(b.urls)) return json({ results: await Promise.all(b.urls.slice(0, 6).map(test)) });
      if (b.dated) {
        const u = String(b.dated), DRX = /(20\d\d)([-_]?)(0[1-9]|1[0-2])\2(0[1-9]|[12]\d|3[01])/;
        const m = DRX.exec(u); if (!m) return err('pas de date dans l’adresse');
        const cur = +(m[1] + m[3] + m[4]), file = u.split('?')[0].split('/').pop();
        const pre = file.slice(0, file.indexOf(m[0]) >= 0 ? file.indexOf(m[0]) : 0);
        const post = file.includes(m[0]) ? file.slice(file.indexOf(m[0]) + m[0].length) : '';
        const esc = (t) => t.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
        const pages = [...new Set([u.slice(0, u.lastIndexOf('/') + 1), ...(b.pages || [])].filter((x) => /^https?:\/\//.test(x)))].slice(0, 4);
        const found = new Map();
        for (const pg of pages) { try {
          const r = await realFetch(pg, { headers: { Accept: 'text/html,*/*' }, redirect: 'follow' }); if (!r.ok) continue;
          const html = (await r.text()).slice(0, 3e6);
          const rx = file.includes(m[0])
            ? new RegExp(esc(pre) + '(20\\d\\d)([-_]?)(\\d\\d)\\2(\\d\\d)' + esc(post).replace(/\d/g, '\\d'), 'g')
            : new RegExp('[^"\'\\s<>]*(20\\d\\d)([-_]?)(\\d\\d)\\2(\\d\\d)[^"\'\\s<>]*\\.zip', 'g');
          for (const hm of html.matchAll(/href\s*=\s*["']([^"']+)["']/gi)) {
            const h = hm[1].replace(/&amp;/g, '&'); rx.lastIndex = 0;
            const mm = rx.exec(h.split('/').pop() || h); if (!mm) continue;
            const d = +(mm[1] + mm[3] + mm[4]); if (d <= cur) continue;
            let abs; try { abs = new URL(h, r.url || pg).href; } catch (e) { continue; }
            if (!found.has(abs)) found.set(abs, d);
          }
        } catch (e) {} }
        const list = [...found].sort((a, c) => c[1] - a[1]).slice(0, 3);
        const tested = await Promise.all(list.map(async ([u2, d]) => ({ ...(await test(u2)), date: d })));
        return json({ current: cur, newer: tested.filter((x) => x.ok) });
      }
      return err('urls ou dated attendu');
    }
    if (p === '/feeds' && method === 'POST') {
      const add = await body();
      if (!Array.isArray(add)) return err('tableau attendu');
      const cfg = await getConfig(), byId = new Map(cfg.map((f) => [f.id, f]));
      add.forEach((f) => f && f.id && f.url && byId.set(f.id, { ...byId.get(f.id), ...f }));
      await CFG.put('feeds', JSON.stringify([...byId.values()]));
      await queue(add.filter((f) => f.kind === 'static').map((f) => f.id));
      await afterChange(true);
      if (add.some((f) => f.kind === 'rt')) 
      return json({ ok: true, count: byId.size, added: add.length });
    }
    if (/^\/feeds\/[^/]+\/key$/.test(p) && (method === 'POST' || method === 'DELETE')) {
      const id = decodeURIComponent(p.split('/')[2]), cfg = await getConfig(), f = cfg.find((x) => x.id === id);
      if (!f) return err('introuvable', 404);
      if (method === 'DELETE') { delete f.auth; delete f.headers; await CFG.put('feeds', JSON.stringify(cfg)); await publish();
        return json({ ok: true, removed: true }); }
      const b = await body();
      const auth = { type: b.type === 'query' ? 'query' : 'header',
        name: String(b.name || (b.type === 'query' ? 'apikey' : 'Authorization')).trim(), prefix: b.prefix ?? '', value: String(b.value || '').trim() };
      if (!auth.value) return json({ ok: false, message: 'Clé vide' }, 400);
      const [tu, th] = withAuth({ ...f, headers: undefined, auth }, f.url, f.kind === 'static' ? { Range: 'bytes=0-1023' } : {});
      try {
        const r = await realFetch(tu, { headers: th, redirect: 'follow' });
        const buf = new Uint8Array(await r.arrayBuffer()), bytes = buf.length;
        const ok = r.ok && bytes > 0 && (f.kind !== 'static' || (buf[0] === 0x50 && buf[1] === 0x4b));
        const msg = ok ? (f.kind === 'static' ? 'Clé valide : le fichier GTFS est accessible.' : 'Clé valide : le flux temps réel répond (' + bytes + ' octets).')
          : r.status === 401 || r.status === 403 ? 'Clé refusée par le serveur (' + r.status + ').'
          : r.status === 429 ? 'Trop de requêtes (429) : la clé semble valide mais la limite est atteinte, réessaie plus tard.'
          : !r.ok ? 'Le serveur répond ' + r.status + '.' : 'Réponse inattendue (ce n’est pas un fichier GTFS / GTFS-RT).';
        if (ok && b.save !== false) {
          f.auth = { ...auth, ok: true, at: new Date().toISOString() }; delete f.headers;
          await CFG.put('feeds', JSON.stringify(cfg)); await publish();
          if (f.kind === 'static') { await queue([f.id]); kickIndex(); }
        }
        return json({ ok, status: r.status, bytes, message: msg, saved: ok && b.save !== false });
      } catch (e) {
        // Test impossible depuis le navigateur (CORS) : la clé est enregistrée et sera
        // vérifiée par le prochain relevé GitHub Actions, qui signalera l'erreur dans Installées.
        if (b.save === false) return json({ ok: false, message: 'Test impossible depuis le navigateur : ' + e.message });
        f.auth = { ...auth, ok: null, at: new Date().toISOString() }; delete f.headers;
        await CFG.put('feeds', JSON.stringify(cfg)); await publish();
        if (f.kind === 'static') { await queue([f.id]); kickIndex(); }
        return json({ ok: true, saved: true, message: 'Clé enregistrée. Test impossible depuis le navigateur (blocage CORS du fournisseur) : elle sera vérifiée au prochain relevé GitHub Actions.' });
      }
    }
    if (p.startsWith('/feeds/') && method === 'PATCH') {
      const id = decodeURIComponent(p.slice(7)), patch = await body(), cfg = await getConfig(), f = cfg.find((x) => x.id === id);
      if (!f) return err('introuvable', 404);
      for (const k of ['name', 'url', 'headers', 'license', 'attribution', 'country', 'network', 'city', 'modes', 'needsKey', 'authInfo', 'authType', 'authName', 'authPrefix'])
        if (k in patch) f[k] = patch[k];
      if ('rtGap' in patch) { const g = Math.round(+patch.rtGap); if (!(g >= 10 && g <= 86400)) return err('rafraîchissement entre 10 s et 24 h'); f.rtGap = g; }
      await CFG.put('feeds', JSON.stringify(cfg)); await publish();
      return json({ ok: true, feed: f });
    }
    if (p === '/feeds/delete' && method === 'POST') {
      const ids = (await body()).ids || [];
      if (!ids.length) return err('aucune source');
      const n = await deleteFeeds(ids); await afterChange(true);
      return json({ ok: true, removed: n });
    }
    if (p.startsWith('/feeds/') && method === 'DELETE') {
      const id = decodeURIComponent(p.slice(7));
      await deleteFeeds([id]); await afterChange(true);
      return json({ ok: true, removed: 1, message: 'Source supprimée : fichiers R2 effacés, nettoyage confié à GitHub Actions' });
    }
    if (p === '/refresh' && method === 'POST') {
      const one = url.searchParams.get('id');
      if (one) {
        const f = (await getConfig()).find((x) => x.id === one);
        if (!f) return err('introuvable', 404);
        /* v383 : demande exclusive — le run ne traitera que cette source,
           pas les autres sources dues (bouton sous chaque source) */
        { const cur = JSON.parse((await CFG.get('only_pending').catch(() => null)) || '[]');
          await CFG.put('only_pending', JSON.stringify([...new Set([...cur, f.id])])); }
        await setStatus(f.id, null); await queue([f.id]);
        const k = await kickIndex();
        if (k.error) return json({ ok: false, queued: true, message: '❌ ' + f.name + ' est en file, mais l’indexation n’a PAS démarré : ' + k.error }, 502);
        return json({ ok: true, run: k.run, message: (k.already ? '⏳ Indexation déjà en cours (run #' + k.run.id + ') : ' + f.name + ' sera traitée par ce run.' : '✅ Mise à jour de ' + f.name + ' lancée, run #' + k.run.id + ' vérifié sur GitHub.') });
      }
      await CFG.put('only_pending', '[]'); /* v383 : mise à jour générale, plus d'exclusivité */
      const forceAll = url.searchParams.get('force') === '1'; /* v480 : bouton Tout réindexer (forcé), même sources inchangées */
      const ids = (await getConfig()).filter((f) => f.kind === 'static').map((f) => f.id);
      if (forceAll) await CFG.put('force_pending', JSON.stringify(ids));
      /* v499 : dispatch d'abord. Avant, publish() (publication complète dans
         le navigateur : listes, meta, groupés relus sur R2) tournait AVANT
         le lancement GitHub : pendant de longues secondes/minutes aucun job
         n'existait et rien ne s'affichait (26.12 21 h 14, aucun run créé).
         La publication suit de toute façon l'indexation dans le workflow ;
         celle du navigateur part après, sans bloquer la réponse. */
      await queue(ids);
      const k = await kickIndex();
      if (!k.error) publish().catch(() => {});
      if (k.error) return json({ ok: false, queued: ids.length, message: '❌ ' + ids.length + ' source(s) en file, mais l’indexation n’a PAS démarré : ' + k.error }, 502);
      return json({ ok: true, run: k.run, message: k.already ? '⏳ Indexation déjà en cours (run #' + k.run.id + ') : les sources en file seront traitées par ce run, rien à relancer.'
        : '✅ ' + (forceAll ? 'Réindexation forcée' : 'Mise à jour') + ' lancée, run #' + k.run.id + ' vérifié sur GitHub.' });
    }
    if (p.startsWith('/gtfs/')) {
      const o = await B.get(p.slice(1));
      if (!o) return err('introuvable', 404);
      return new Response(await o.arrayBuffer(), { headers: { 'Content-Type': 'application/zip' } });
    }
    if (p.startsWith('/rt/')) {
      const id = p.slice(4).replace(/\.pb$/, '');
      const r = await realFetch(PUBLIC_BASE + '/rt/' + encodeURIComponent(id) + '.pb?cors=1', { cache: 'no-store' });
      if (r.ok) return new Response(await r.arrayBuffer(), { headers: { 'Content-Type': 'application/x-protobuf' } });
      return err('flux pas encore copié (patiente le prochain passage GitHub, 5 min max.)', 503);
    }
    return err('route inconnue : ' + p, 404);
  }

  window.fetch = function (input, init) {
    const u = typeof input === 'string' ? input : input?.url || '';
    if (!u.startsWith('https://busdirect.local/') && u !== 'https://busdirect.local') return realFetch(input, init);
    const req = new Request(u, init);
    return route(req, new URL(u)).catch((e) => err(e.message || String(e), 500));
  };

  // Import d'un .zip avec barre de progression : envoi signé direct vers R2 (plus de limite 100 Mo)
  window.bdAdminUpload = async function (file, id, meta, onProgress) {
    const sig = new Uint8Array(await file.slice(0, 4).arrayBuffer());
    if (sig[0] !== 0x50 || sig[1] !== 0x4b) throw new Error('ce fichier n’est pas un zip');
    const s = await sign('PUT', PRIV, 'gtfs/' + id + '.zip', {}, 'UNSIGNED-PAYLOAD', 'application/zip');
    await new Promise((resolve, reject) => {
      const x = new XMLHttpRequest();
      x.open('PUT', s.url);
      for (const [n, v] of Object.entries(s.headers)) x.setRequestHeader(n, v);
      x.upload.onprogress = (e) => { if (e.lengthComputable && onProgress) onProgress(e.loaded / e.total); };
      x.onload = () => (x.status >= 200 && x.status < 300 ? resolve() : reject(new Error('R2 ' + x.status + ' : envoi refusé (vérifie les clés R2 et la règle CORS du compartiment)')));
      x.onerror = () => reject(new Error('envoi interrompu (réseau ou règle CORS du compartiment R2)'));
      x.send(file);
    });
    const feed = { id, kind: 'static', uploaded: true, url: 'r2://gtfs/' + id + '.zip', name: meta.name || id,
      country: (meta.country || '').toUpperCase(), city: meta.city || '', network: meta.network || '',
      license: meta.license || '', attribution: meta.attribution || meta.network || meta.name || '' };
    const cfg = (await getConfig()).filter((f) => f.id !== id); cfg.push(feed);
    await CFG.put('feeds', JSON.stringify(cfg));
    await CFG.put('meta:' + id, JSON.stringify({ updated: new Date().toISOString() }));
    await setStatus(id, null); await queue([id]); await afterChange(true);
    return { ok: true, id, size: file.size };
  };
})();
