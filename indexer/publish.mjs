// Publication des fichiers publics (start.json groupé, listes, consommation) par GitHub Actions.
// Lancé après l'indexation GTFS, après la préparation des adresses, et par le workflow temps réel.
import { withCfg } from '../refresh.js';
import { publishPub, publishUsage } from '../publish.js';
import { combineEngines } from './combine.mjs';

export async function publishAll(rawBucket) {
  const env = withCfg({ BUCKET: rawBucket, CF_ACCOUNT_ID: process.env.CF_ACCOUNT_ID, CF_ANALYTICS_TOKEN: process.env.CF_ANALYTICS_TOKEN });
  await combineEngines(env).catch((e) => console.warn('moteurs combinés : ' + e.message));
  const changed = await publishPub(env);
  console.log(changed ? 'pub/start.json + listes republiés' : 'listes publiques inchangées');
  await publishUsage(env).then((u) => { if (u) console.log('pub/usage.json republié'); })
    .catch((e) => console.warn('consommation : ' + e.message));
  return changed;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { r2Buckets } = await import('./r2.mjs');
  publishAll(await r2Buckets()).catch((e) => { console.error(e); process.exit(1); });
}
