// Aligne le cron du Worker temps réel sur le réglage Sources « Temps réel (GTFS-RT) ».
// Lancé par le job « cron » du workflow d'indexation quand le réglage change dans Sources.
import { withCfg, getSettings } from '../refresh.js';

export function cronFor(gapS) {
  const g = Math.max(10, +gapS || 600);
  if (g < 60) return '* * * * *'; // le Worker fait plusieurs passages dans l'exécution
  const m = Math.round(g / 60);
  if (m < 60) return '*/' + m + ' * * * *';
  const h = Math.round(m / 60);
  if (h < 24) return '0 */' + h + ' * * *';
  return '0 0 * * *';
}

export async function syncCron(rawBucket) {
  const env = withCfg({ BUCKET: rawBucket });
  const gap = +(await getSettings(env)).rtGapAll || 600;
  const cron = cronFor(gap);
  const account = process.env.CF_ACCOUNT_ID, token = process.env.CF_API_TOKEN;
  if (!account || !token) { console.log('cron non synchronisé : secret CF_API_TOKEN manquant (réglage ' + gap + ' s, cron voulu ' + cron + ')'); return false; }
  const r = await fetch('https://api.cloudflare.com/client/v4/accounts/' + account + '/workers/scripts/busdirectv2/schedules', {
    method: 'PUT', headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
    body: JSON.stringify([{ cron }]) });
  const j = await r.json().catch(() => ({}));
  if (!r.ok || j.success === false) throw new Error('Cloudflare ' + r.status + ' : ' + JSON.stringify(j.errors || j).slice(0, 200));
  console.log('cron du Worker aligné sur le réglage Sources : ' + gap + ' s → ' + cron);
  return true;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { r2Buckets } = await import('./r2.mjs');
  syncCron(await r2Buckets()).catch((e) => { console.error(e); process.exit(1); });
}
