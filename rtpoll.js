// Récupération des flux GTFS-RT toutes les 30 s (cron chaque minute + 2e passage 30 s plus tard).
// Chaque flux est copié tel quel dans R2 : rt/<id>.pb. L'app et l'API lisent uniquement cette copie,
// le site d'origine n'est donc appelé qu'une fois toutes les 30 s, quel que soit le nombre d'utilisateurs.
import { getConfig } from './refresh.js';
import { withAuth } from './auth.js';

// Forfait gratuit : 50 sous-requêtes par exécution et 1 million d'écritures R2 par mois.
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

async function pass(env, feeds, state) {
  await Promise.all(feeds.map(async (f) => {
    const s = (state[f.id] ||= {});
    const last = Math.max(s.tried || 0, 0);
    if (Date.now() - last < minGap(f) - Math.min(5e3, minGap(f) / 4)) return; // trop tôt pour ce flux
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
      s.hash = hash; s.changed = s.at;
    } catch (e) { s.err = e.name === 'AbortError' ? 'délai dépassé' : e.message; s.errAt = Date.now(); }
  }));
}

export async function pollRt(env, { passes = 2, gap = 30e3 } = {}) {
  const all = (await getConfig(env)).filter((f) => f.kind === 'rt' && f.poll !== false);
  const feeds = all.slice(0, RT_MAX(env));
  if (!feeds.length) return;
  const state = JSON.parse((await env.CFG.get('rt_state')) || '{}');
  // Nombre de passages par minute selon le plus petit rafraîchissement choisi (10 s → 6 passages, 30 s → 2, 60 s et plus → 1),
  // en restant sous la limite de 50 requêtes par exécution du forfait gratuit
  const minG = Math.min(...feeds.map((f) => minGap(f) / 1000));
  passes = Math.max(1, Math.min(6, Math.floor(60 / Math.max(10, minG)), Math.floor(46 / Math.max(1, feeds.length * 2))));
  gap = 60e3 / passes;
  const t0 = Date.now();
  for (let i = 0; i < passes; i++) {
    if (i) await new Promise((r) => setTimeout(r, Math.max(0, t0 + i * gap - Date.now())));
    await pass(env, feeds, state);
  }
  for (const id of Object.keys(state)) if (!all.some((f) => f.id === id)) delete state[id];
  state._ = { at: Date.now(), polled: feeds.length, skipped: all.length - feeds.length, max: RT_MAX(env) };
  await env.CFG.put('rt_state', JSON.stringify(state));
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
