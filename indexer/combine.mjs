// Rattrapage des moteurs combinés par période, sans réindexation complète.
// Les index publiés avant le fichier combiné (meta.rtPacks sans « one ») obligent le téléphone
// à lire le moteur en 4 plages. Ici, GitHub Actions fabrique les fichiers combinés à partir
// des morceaux déjà dans R2 (base + communes + calendrier + période, concaténés tels quels,
// même empreinte que l'indexeur), les annonce dans meta.json, et la publication qui suit
// met à jour pub/start.json. Idempotent : rien à faire si « one » est déjà complet.
import { createHash } from 'node:crypto';
import { getConfig } from '../refresh.js';

const hashOf = (u) => createHash('sha1').update('gz7|').update(u).digest().subarray(0, 8).toString('hex');

async function slice(B, key, [off, len]) {
  const o = await B.get(key, { range: { offset: off, length: len } });
  if (!o) throw new Error('morceau absent : ' + key + ' @' + off);
  const u = new Uint8Array(await o.arrayBuffer());
  if (u.length !== len) throw new Error('morceau tronqué : ' + key + ' @' + off + ' (' + u.length + '/' + len + ')');
  return u;
}

export async function combineEngines(env) {
  let made = 0, metas = 0;
  for (const f of (await getConfig(env)).filter((x) => x.kind === 'static')) {
    const mo = await env.BUCKET.get('idx/' + f.id + '/meta.json').catch(() => null);
    if (!mo) continue;
    const meta = await mo.json().catch(() => null);
    if (!meta || !meta.rtPacks) continue;
    let changed = false;
    for (const [HF, P] of Object.entries(meta.rtPacks)) {
      if (!P || !Array.isArray(P.w) || !P.b || !P.g || !P.c) continue;
      if (Array.isArray(P.one) && P.one.length === P.w.length && P.one.every((o) => o && o.h)) continue;
      const packKey = 'idx/' + f.id + '/o/' + HF + '.json';
      const [b, g, c] = await Promise.all([slice(env.BUCKET, packKey, P.b), slice(env.BUCKET, packKey, P.g), slice(env.BUCKET, packKey, P.c)]);
      const ONE = [];
      for (let k = 0; k < P.w.length; k++) {
        const w = await slice(env.BUCKET, packKey, P.w[k]);
        const parts = [b, g, c, w];
        const one = new Uint8Array(parts.reduce((a, x) => a + x.length, 0)), offs = [];
        let o = 0; for (const part of parts) { one.set(part, o); offs.push([o, part.length]); o += part.length; }
        const h = hashOf(one), key = 'idx/' + f.id + '/o/' + h + '.json';
        if (!(await env.BUCKET.head(key).catch(() => null))) {
          await env.BUCKET.put(key, one, { httpMetadata: { contentType: 'application/octet-stream', cacheControl: 'public, max-age=31536000, immutable' } });
          made++;
        }
        ONE.push({ h, b: offs[0], g: offs[1], c: offs[2], w: offs[3] });
      }
      P.one = ONE; changed = true;
      console.log('moteur combiné : ' + f.id + ' · ' + ONE.length + ' période(s)');
    }
    if (changed) {
      await env.BUCKET.put('idx/' + f.id + '/meta.json', JSON.stringify(meta),
        { httpMetadata: { contentType: 'application/json', cacheControl: 'no-cache' } });
      metas++;
    }
  }
  return { made, metas };
}
