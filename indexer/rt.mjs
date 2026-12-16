// Temps réel + publication + ménage, par GitHub Actions (remplace le cron du Worker).
// Le workflow tourne toutes les 5 minutes (minimum GitHub) : chaque passage copie les flux
// GTFS-RT dus dans R2 (rt/<id>.pb + copie groupée rt/all.pb), republie les listes publiques
// si besoin, et fait le ménage demandé depuis la page Sources (purge, corbeille, .zip orphelins).
// L'intervalle vient du réglage Sources « Temps réel (GTFS-RT) » (rtGap de chaque flux) :
// en dessous de 5 minutes, l'exécution boucle jusqu'au passage suivant pour tenir l'intervalle
// choisi (dépôt public : minutes Actions illimitées). RT_LOOP_SECONDS force une autre durée.
import { withCfg, housekeeping, sweepGtfs, getSettings } from '../refresh.js';
import { pollRt, buildRtBundle, getRtFeeds } from '../rtpoll.js';
import { publishAll } from './publish.mjs';

// Plan de boucle : chaque exécution reste en vie indéfiniment et relève au rythme Sources.
// GitHub coupe une exécution après 6 heures : la boucle vise 5 h 50, et le passage planifié
// suivant, en attente derrière (concurrence du workflow), prend le relais sans trou ni chevauchement.
export function rtLoopPlan(gapS, forcedS) {
  const gap = Math.max(10, +gapS || 30);
  const loopS = forcedS != null && forcedS !== '' ? Math.max(0, Math.min(21000, +forcedS || 0)) : 21000;
  return { gapS: gap, loopS, sleepS: Math.min(60, gap) };
}

export async function main(rawBucket) {
  const env = withCfg({ BUCKET: rawBucket });
  const feeds0 = await getRtFeeds(env);
  const gapS = (await getSettings(env)).rtGapAll || (feeds0.length ? Math.min(...feeds0.map((f) => +f.rtGap || 30)) : 30);
  const plan = rtLoopPlan(gapS, process.env.RT_LOOP_SECONDS);
  console.log('Temps réel : intervalle Sources ' + plan.gapS + ' s' + (plan.loopS ? ', boucle de ' + plan.loopS + ' s au rythme Sources' : ', un relevé unique'));
  const tEnd = Date.now() + plan.loopS * 1000;
  let nextPub = 0; // publication (listes + consommation) toutes les 30 minutes pendant la boucle
  for (;;) {
    const t0 = Date.now();
    const changed = await pollRt(env);
    const head = await env.BUCKET.head('rt/all.pb').catch(() => null);
    if (!changed && (!head || +(head.customMetadata?.gap || 0) !== plan.gapS)) { // absent, ou intervalle Sources changé : réécrire l'en-tête
      const feeds = await getRtFeeds(env);
      if (feeds.length) await buildRtBundle(env, feeds).catch((e) => console.warn('copie groupée : ' + e.message));
    }
    if (Date.now() >= nextPub) { nextPub = Date.now() + 30 * 60e3; await publishAll(rawBucket).catch((e) => console.warn('publication : ' + e.message)); }
    if (Date.now() >= tEnd) break;
    const wait = Math.min(plan.sleepS * 1000 - (Date.now() - t0), tEnd - Date.now());
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
  }
  await housekeeping(env, console.log).catch((e) => console.warn('ménage : ' + e.message));
  await sweepGtfs(env).catch(() => {});
  await publishAll(rawBucket);
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { r2Buckets } = await import('./r2.mjs');
  main(await r2Buckets()).catch((e) => { console.error(e); process.exit(1); });
}
