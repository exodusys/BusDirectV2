// Récupération des flux GTFS-RT toutes les 30 s (cron chaque minute + 2e passage 30 s plus tard).
// Chaque flux est copié tel quel dans R2 : rt/<id>.pb. L'app et l'API lisent uniquement cette copie,
// le site d'origine n'est donc appelé qu'une fois toutes les 30 s, quel que soit le nombre d'utilisateurs.
import { getConfig } from './refresh.js';
import { withAuth } from './auth.js';

// Forfait gratuit : 50 sous-requêtes par exécution et 1 million d'écritures R2 par mois.
// 10 flux × 2 passages × 2 requêtes = 40 requêtes ; 10 × 2 × 43 200 min ≈ 864 000 écritures/mois.
const RT_MAX = (env) => +env.RT_MAX || 10;
export const RT_FRESH_MS = 120e3; // au-delà, la copie est considérée trop vieille

async function digest(buf) {
  const h = new Uint8Array(await crypto.subtle.digest('SHA-1', buf));
  return [...h.slice(0, 8)].map((b) => b.toString(16).padStart(2, '0')).join('');
}

async function pass(env, feeds, state) {
  await Promise.all(feeds.map(async (f) => {
    const s = (state[f.id] ||= {});
    try {
      const [u, h] = withAuth(f);
      const ac = new AbortController(), t = setTimeout(() => ac.abort(), 12e3);
      const r = await fetch(u, { headers: h, signal: ac.signal }).finally(() => clearTimeout(t));
      if (!r.ok) throw new Error('HTTP ' + r.status);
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
export async function rtCached(env, id) {
  const o = await env.BUCKET.get('rt/' + id + '.pb');
  if (!o) return null;
  const at = +(o.customMetadata?.at || 0);
  if (Date.now() - at > RT_FRESH_MS) { o.body?.cancel?.(); return null; }
  return { obj: o, at };
}
