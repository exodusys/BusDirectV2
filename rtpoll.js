// Récupération des flux GTFS-RT toutes les 30 s (cron chaque minute + 2e passage 30 s plus tard).
// Chaque flux est copié tel quel dans R2 : rt/<id>.pb, plus une copie groupée rt/all.pb qui réunit tous
// les flux en un seul fichier : l'app la lit directement sur le compartiment public, en une seule demande,
// sans passer par le Worker. Le site d'origine n'est appelé qu'une fois toutes les 30 s, quel que soit
// le nombre d'utilisateurs.
import { getConfig, getSettings } from './refresh.js';
import { withAuth } from './auth.js';

// GitHub Actions toutes les 5 minutes (voir indexer/rt.mjs) : 1 million d'écritures R2 par mois gratuites.
// 10 flux × 2 passages × 2 requêtes = 40 requêtes ; 10 × 2 × 43 200 min ≈ 864 000 écritures/mois.
const RT_MAX = (env) => +env.RT_MAX || 10;
export const RT_FRESH_MS = 120e3; // au-delà, la copie est considérée trop vieille
// Intervalle minimal par flux (30 s). opentransportdata.swiss, plan GTFS-RT : 5 appels / minute,
// quota illimité → 2 appels par minute laissent 3 appels de marge (test de la clé, etc.).
export const minGap = (f) => (+f.rtGap || 30) * 1000;

async function digest(buf) {
  const h = new Uint8Array(await crypto.subtle.digest('SHA-1', buf));
  return [...h.slice(0, 8)].map((b) => b.toString(16).padStart(2, '0')).join('');
}

async function pass(env, feeds, state, t0 = Date.now(), first = true) {
  let changed = 0;
  await Promise.all(feeds.map(async (f) => {
    const s = (state[f.id] ||= {}), g = minGap(f);
    if (g >= 60e3) { // source lente : relevée selon l'horloge (ex. 300 s → 12:00, 12:05, 12:10…), sans mémoriser l'heure du dernier essai
      if (!first || Math.floor(t0 / g) === Math.floor((t0 - 60e3) / g)) return;
    } else { const last = Math.max(s.tried || 0, 0); if (Date.now() - last < g - Math.min(5e3, g / 4)) return; } // trop tôt pour ce flux
    if (s.backoff && Date.now() < s.backoff) return; // quota dépassé : on attend
    s.tried = Date.now();
    try {
      const [u, h] = withAuth(f);
      const ac = new AbortController(), t = setTimeout(() => ac.abort(), 12e3);
      const r = await fetch(u, { headers: h, signal: ac.signal }).finally(() => clearTimeout(t));
      if (r.status === 429 || r.status === 403) {
        const txt = (await r.text().catch(() => '')).slice(0, 120);
        s.backoff = Date.now() + (r.status === 429 ? 5 : 30) * 60e3; // 5 min (débit) ou 30 min (quota du plan)
        throw new Error((r.status === 429 ? 'trop de requêtes (quota)' : 'accès refusé / quota du plan') + (txt ? ' : ' + txt : '') + ' — pause jusqu’à ' + new Date(s.backoff).toISOString().slice(11, 16) + ' UTC');
      }
      if (!r.ok) throw new Error('HTTP ' + r.status);
      s.backoff = 0;
      const buf = await r.arrayBuffer(), hash = await digest(buf);
      s.at = Date.now(); s.size = buf.byteLength; s.err = null;
      if (hash === s.hash) return; // flux identique : pas d'écriture R2 inutile
      await env.BUCKET.put('rt/' + f.id + '.pb', buf, { httpMetadata: { contentType: 'application/x-protobuf' }, customMetadata: { at: String(s.at) } });
      s.hash = hash; s.changed = s.at; changed++;
    } catch (e) { s.err = e.name === 'AbortError' ? 'délai dépassé' : e.message; s.errAt = Date.now(); }
  }));
  return changed;
}

// Copie groupée : « BDRT1\n », puis pour chaque flux [longueur d'en-tête u32le][en-tête JSON {id,at,len}][protobuf tel quel]
export async function buildRtBundle(env, feeds) {
  const enc = new TextEncoder(), chunks = [enc.encode('BDRT1\n')];
  for (const f of feeds) {
    const o = await env.BUCKET.get('rt/' + f.id + '.pb').catch(() => null);
    if (!o) continue;
    const buf = new Uint8Array(await o.arrayBuffer());
    const head = enc.encode(JSON.stringify({ id: f.id, at: +(o.customMetadata?.at || 0), len: buf.length, gap: +f.rtGap || 0 })); // gap : intervalle Sources, appris par le téléphone à chaque lecture
    const len = new Uint8Array(4); new DataView(len.buffer).setUint32(0, head.length, true);
    chunks.push(len, head, buf);
  }
  if (chunks.length === 1) return;
  const all = new Uint8Array(chunks.reduce((a, c) => a + c.length, 0));
  let o = 0; for (const c of chunks) { all.set(c, o); o += c.length; }
  await env.BUCKET.put('rt/all.pb', all, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'no-cache' }, customMetadata: { at: String(Date.now()), gap: String(feeds[0]?.rtGap || 0) } });
}
// Lecture de la copie groupée (Map id → {buf, at}), ou null si elle n'existe pas encore
export async function rtBundle(env, ids) {
  const o = await env.BUCKET.get('rt/all.pb').catch(() => null);
  if (!o) return null;
  const u = new Uint8Array(await o.arrayBuffer()), magic = 'BDRT1\n';
  if (u.length < magic.length || new TextDecoder().decode(u.subarray(0, magic.length)) !== magic) return null;
  const out = new Map(), dec = new TextDecoder();
  let p = magic.length;
  while (p + 4 <= u.length) {
    const hl = new DataView(u.buffer, u.byteOffset + p, 4).getUint32(0, true); p += 4;
    if (p + hl > u.length) break;
    const head = JSON.parse(dec.decode(u.subarray(p, p + hl))); p += hl;
    if (p + head.len > u.length) break;
    if (!ids || ids.includes(head.id)) out.set(head.id, { buf: u.subarray(p, p + head.len), at: head.at || 0, gap: +head.gap || 0 });
    p += head.len;
  }
  return out.size ? out : null;
}

export async function getRtFeeds(env) {
  const feeds = (await getConfig(env)).filter((f) => f.kind === 'rt' && f.poll !== false).slice(0, RT_MAX(env));
  const g = +(await getSettings(env)).rtGapAll || 0; // réglage Sources « Temps réel (GTFS-RT) » : il fait foi sur chaque flux
  if (g) for (const f of feeds) f.rtGap = g;
  return feeds;
}
export async function pollRt(env, { passes = 2, gap = 30e3 } = {}) {
  const feeds = await getRtFeeds(env);
  if (!feeds.length) return 0;
  const state = JSON.parse((await env.CFG.get('rt_state')) || '{}');
  const sig = (st) => JSON.stringify(feeds.map((f) => [f.id, st[f.id]?.err || null, st[f.id]?.backoff || 0]));
  const sig0 = sig(state);
  // Nombre de passages par minute selon le plus petit rafraîchissement choisi (10 s → 6 passages, 30 s → 2, 60 s et plus → 1),
  // en restant sous la limite de 50 requêtes par exécution du forfait gratuit
  const minG = Math.min(...feeds.map((f) => minGap(f) / 1000));
  passes = Math.max(1, Math.min(6, Math.floor(60 / Math.max(10, minG)), Math.floor(34 / Math.max(1, feeds.length * 2)))); // marge pour la copie groupée
  gap = 60e3 / passes;
  const t0 = Date.now();
  let rtChanged = 0;
  for (let i = 0; i < passes; i++) {
    if (i) await new Promise((r) => setTimeout(r, Math.max(0, t0 + i * gap - Date.now())));
    rtChanged += await pass(env, feeds, state, t0, i === 0);
  }
  if (rtChanged) await buildRtBundle(env, feeds).catch((e) => console.log('copie temps réel groupée : ' + e.message));
  for (const id of Object.keys(state)) if (!feeds.some((f) => f.id === id)) delete state[id];
  // L'état n'est réécrit que s'il a vraiment changé (erreur, pause, source ajoutée/retirée), sinon une fois par jour
  // (pour l'affichage dans sources.html). Les sources lentes suivent l'horloge : rien à mémoriser entre deux relevés.
  const lastW = state._?.w || 0, changed = sig(state) !== sig0;
  if (!changed && Date.now() - lastW < 24 * 3600e3) return rtChanged;
  state._ = { at: Date.now(), w: Date.now(), polled: feeds.length, skipped: 0, max: RT_MAX(env) };
  await env.CFG.put('rt_state', JSON.stringify(state));
  return rtChanged;
}

// Lecture de la copie R2 (null si absente ou trop vieille)
// maxAge : pour les flux suivis par le cron, on préfère une copie un peu vieille à un appel direct (quota)
export async function rtCached(env, id, maxAge = RT_FRESH_MS) {
  const o = await env.BUCKET.get('rt/' + id + '.pb');
  if (!o) return null;
  const at = +(o.customMetadata?.at || 0);
  if (Date.now() - at > maxAge) { o.body?.cancel?.(); return null; }
  return { obj: o, at };
}
// Le flux est-il récupéré par le cron ? (alors jamais d'appel direct vers le site d'origine)
export async function isPolled(env, feeds, id) {
  const rt = feeds.filter((f) => f.kind === 'rt' && f.poll !== false);
  return rt.slice(0, RT_MAX(env)).some((f) => f.id === id);
}
