// Publication des fichiers publics (start.json groupé, listes) par GitHub Actions.
// Lancé après l'indexation GTFS et après la préparation des adresses.
// Avec l'argument « consommation » (job dédié, déclenché uniquement par l'ouverture
// ou l'actualisation de l'écran Consommation) : publie seulement pub/usage.json,
// toujours, sans toucher aux listes ni indexer quoi que ce soit.
import { withCfg, progHub } from '../refresh.js';
import { publishPub, publishUsage } from '../publish.js';

const envOf = (rawBucket) => withCfg({ BUCKET: rawBucket, _bdCache: 1, /* v384 : config/meta partagés */ CF_ACCOUNT_ID: process.env.CF_ACCOUNT_ID, CF_ANALYTICS_TOKEN: process.env.CF_ANALYTICS_TOKEN });

export async function publishAll(rawBucket, usage = false) {
  const env = envOf(rawBucket);
  /* v380 : publication automatique en fin de toute indexation (GTFS et Adresses & lieux, manuelle ou planifiée) ; au passage planifié sans indexation due selon Sources, rien. v335 : au passage planifié, publication seulement si une indexation due selon la
     fréquence Sources vient de traiter quelque chose (drapeau pub_pending posé par
     refresh.js / geo.mjs). Lancement manuel ou depuis Sources : toujours. */
  if (process.env.GITHUB_EVENT_NAME === 'schedule' && (await env.CFG.get('pub_pending').catch(() => null)) !== '1') {
    console.log('publication : aucune mise à jour due selon la fréquence Sources, rien à publier');
    return false;
  }
  const P = progHub(env);
  try { const old = JSON.parse((await env.CFG.get('progress').catch(() => null)) || 'null'); if (old && old.items && Date.now() - (old.updatedAt || 0) < 6 * 3600e3) { P.items = old.items; P.startedAt = old.startedAt || Date.now(); } } catch {}
  P.phase = 'publication';
  env.onProgress = async (pct, step) => { await P.set('__publication', { kind: 'publication', name: 'Publication des listes et groupés', state: pct >= 100 ? 'done' : 'running', pct, step, phase: 'publication', startedAt: P.items.__publication?.startedAt || Date.now(), endedAt: pct >= 100 ? Date.now() : null, error: null }, pct >= 100); };
  await env.onProgress(1, 'Publication : démarrage');
  const changed = await publishPub(env);
  await env.onProgress(100, changed ? 'Publication terminée' : 'Publication : rien de modifié');
  P.phase = 'terminé'; P._dirty = true; await P.flush(true);
  await env.CFG.put('pub_pending', '0').catch(() => {});
  console.log(changed ? 'pub/start.json + listes republiés' : 'listes publiques inchangées');
  if (usage) await publishUsage(env, true).then((u) => { if (u) console.log('pub/usage.json republié'); })
    .catch((e) => console.warn('consommation : ' + e.message));
  return changed;
}

export async function publishUsageOnly(rawBucket) {
  const ok = await publishUsage(envOf(rawBucket), true);
  console.log(ok ? 'pub/usage.json republié (à la demande)' : 'consommation non publiée : identifiant ou jeton Cloudflare manquant');
  return ok;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { r2Buckets } = await import('./r2.mjs');
  const bucket = await r2Buckets();
  (process.argv.includes('consommation') ? publishUsageOnly(bucket) : publishAll(bucket))
    .catch((e) => { console.error(e); process.exit(1); });
}
