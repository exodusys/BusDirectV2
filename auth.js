// Requête vers une source avec sa clé API (en-tête ou paramètre d'URL)
export function withAuth(f, u, extra = {}) {
  const h = { 'User-Agent': 'BusDirect', ...extra, ...(f.headers || {}) };
  let url = u || f.url;
  const a = f.auth;
  if (a && a.value) {
    if (a.type === 'query') { const x = new URL(url); x.searchParams.set(a.name || 'apikey', a.value); url = x.toString(); }
    else h[a.name || 'Authorization'] = (a.prefix || '') + a.value;
  }
  return [url, h];
}

