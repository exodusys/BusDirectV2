// Temps réel + publication + ménage, par GitHub Actions (remplace le cron du Worker).
// Le workflow tourne toutes les 5 minutes (minimum GitHub) : chaque passage copie les flux
// GTFS-RT dus dans R2 (rt/<id>.pb + copie groupée rt/all.pb), republie les listes publiques
// si besoin, et fait le ménage demandé depuis la page Sources (purge, corbeille, .zip orphelins).
// Variable RT_LOOP_SECONDS (dépôt public uniquement, minutes illimitées) : boucle de relevés
// pendant ce nombre de secondes à chaque exécution, pour garder un temps réel à 30 s.
import { withCfg, housekeeping, sweepGtfs } from '../refresh.js';
import { pollRt, buildRtBundle, getRtFeeds } from '../rtpoll.js';
import { publishAll } from './publish.mjs';

export async function main(rawBucket) {
  const env = withCfg({ BUCKET: rawBucket });
  const loopS = Math.max(0, Math.min(1500, +process.env.RT_LOOP_SECONDS || 0));
  const tEnd = Date.now() + loopS * 1000;
  for (;;) {
    const changed = await pollRt(env);
    if (!changed && !(await env.BUCKET.head('rt/all.pb').catch(() => null))) {
      const feeds = await getRtFeeds(env);
      if (feeds.length) await buildRtBundle(env, feeds).catch((e) => console.warn('copie groupée : ' + e.message));
    }
    if (Date.now() >= tEnd) break;
    await new Promise((r) => setTimeout(r, Math.min(30000, Math.max(1000, tEnd - Date.now()))));
  }
  await housekeeping(env, console.log).catch((e) => console.warn('ménage : ' + e.message));
  await sweepGtfs(env).catch(() => {});
  await publishAll(rawBucket);
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { r2Buckets } = await import('./r2.mjs');
  main(await r2Buckets()).catch((e) => { console.error(e); process.exit(1); });
}
