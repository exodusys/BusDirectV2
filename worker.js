// Worker BusDirect : relève le temps réel GTFS-RT et l'écrit dans R2.
// Le téléphone lit ensuite rt/all.pb directement sur le compartiment public,
// sans passer par ce Worker. Le rythme vient du réglage Sources
// « Temps réel (GTFS-RT) », lu dans R2 à chaque passage du cron (toutes les minutes).
import { routed } from './bucket.js';
import { withCfg } from './refresh.js';
import { pollRt, buildRtBundle, getRtFeeds } from './rtpoll.js';

const envOf = (env) => withCfg({ BUCKET: routed(env.BUCKET, env.PUBLIC) });

export default {
  async scheduled(event, env, ctx) {
    ctx.waitUntil((async () => {
      const e = envOf(env);
      const changed = await pollRt(e);
      if (!changed) { // fichier groupé absent ou intervalle Sources changé : le réécrire
        const feeds = await getRtFeeds(e);
        const head = await e.BUCKET.head('rt/all.pb').catch(() => null);
        const gap = feeds.length ? Math.min(...feeds.map((f) => +f.rtGap || 30)) : 0;
        if (feeds.length && (!head || +(head.customMetadata?.gap || 0) !== gap))
          await buildRtBundle(e, feeds).catch((err) => console.log('copie groupée : ' + err.message));
      }
    })());
  },
  async fetch() {
    return new Response('BusDirect temps réel : ce Worker relève les flux et les écrit dans R2. L\'app lit R2 en direct.', { status: 200 });
  },
};
