// Worker BusDirect : relève le temps réel GTFS-RT et l'écrit dans R2.
// Le téléphone lit ensuite rt/<id>.pb directement sur le compartiment public,
// sans passer par ce Worker. Le rythme vient du réglage Sources
// « Temps réel (GTFS-RT) », lu dans R2 à chaque passage du cron (toutes les minutes).
import { routed } from './bucket.js';
import { withCfg } from './refresh.js';
import { pollRt } from './rtpoll.js';

const envOf = (env) => withCfg({ BUCKET: routed(env.BUCKET, env.PUBLIC) });

export default {
  async scheduled(event, env, ctx) {
    ctx.waitUntil((async () => {
      const e = envOf(env);
      await pollRt(e);
    })());
  },
  async fetch() {
    return new Response('BusDirect temps réel : ce Worker relève les flux et les écrit dans R2. L\'app lit R2 en direct.', { status: 200 });
  },
};
