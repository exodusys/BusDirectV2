// Deux compartiments R2 vus comme un seul :
//  - privé (busdirect-gtfs) : fichiers GTFS, configuration, clés API, état
//  - public (busdirect-public) : index des horaires (idx/), adresses (geo/), copies temps réel (rt/)
// Le compartiment public est lu directement par l'app (domaine public R2) : ces lectures ne comptent pas
// dans un serveur intermédiaire : il n'y en a plus.
export const PUBLIC_PREFIXES = ['idx/', 'geo/', 'rt/', 'pub/']; // pub/ : liste des sources et des fichiers de recherche, lus par l'app
const isPub = (k) => PUBLIC_PREFIXES.some((p) => String(k || '').startsWith(p));

export function routed(priv, pub) {
  if (!pub) return priv;
  const pick = (k) => (isPub(k) ? pub : priv);
  return {
    priv, pub,
    head: (k) => pick(k).head(k),
    get: (k, o) => pick(k).get(k, o),
    put: (k, v, o) => pick(k).put(k, v, o),
    async delete(keys) {
      keys = [].concat(keys);
      const a = keys.filter((k) => !isPub(k)), b = keys.filter(isPub);
      await Promise.all([a.length ? priv.delete(a) : null, b.length ? pub.delete(b) : null]); /* v384 : privé/public en parallèle */
    },
    async list(opt = {}) {
      const prefix = opt.prefix || '';
      if (prefix) return pick(prefix).list(opt);
      // sans préfixe (mesure du stockage) : d'abord le privé, puis le public
      const c = String(opt.cursor || '');
      if (!c.startsWith('pub:')) {
        const l = await priv.list({ ...opt, cursor: c.startsWith('priv:') ? c.slice(5) || undefined : undefined });
        if (l.truncated) return { ...l, cursor: 'priv:' + l.cursor };
        return { ...l, truncated: true, cursor: 'pub:' };
      }
      const l = await pub.list({ ...opt, cursor: c.slice(4) || undefined });
      return { ...l, cursor: l.truncated ? 'pub:' + l.cursor : undefined };
    },
  };
}
