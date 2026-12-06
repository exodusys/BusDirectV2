// Indexation des GTFS par GitHub Actions : traite toute la file d'attente (sans les limites du Worker).
import { withCfg, runBatch, emptyTrash } from '../refresh.js';

export async function main(BUCKET, maxMs = 5 * 3600e3) {
  const env = withCfg({ BUCKET, INDEXER_RUN: 'github' });
  await env.CFG.put('lock', '0'); // une seule exécution à la fois (groupe de concurrence GitHub)
  await emptyTrash(env, 5000);
  const res = await runBatch(env, { batch: 100000, maxMs, by: 'github', parallel: +process.env.PARALLEL || 4 });
  await emptyTrash(env, 5000); // fichiers des sources supprimées pendant l'exécution
  for (const r of res) console.log(`${r.id} : ${r.status}${r.stops != null ? ` (${r.stops} arrêts, ${r.trips} courses)` : ''}`);
  console.log(`${res.length} source(s) traitée(s).`);
  return res;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { r2Bucket } = await import('./r2.mjs');
  main(r2Bucket()).catch((e) => { console.error(e); process.exit(1); });
}
