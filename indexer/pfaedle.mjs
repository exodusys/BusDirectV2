// Tracés pfaedle : accroche chaque course GTFS au réseau OpenStreetMap (route et rail),
// produit shapes.txt, compressé en Brotli niveau 11, rangé dans R2 geo/<CC>/pfaedle/<source>/shapes.txt.br
// pfaedle : GPL-3.0, exécuté comme outil séparé (Docker) ; tracés © contributeurs OpenStreetMap (ODbL)
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync, rmSync } from 'node:fs';
import { brotliCompress, constants as ZC } from 'node:zlib';
const br11 = (b) => new Promise((res, rej) => brotliCompress(b, { params: { [ZC.BROTLI_PARAM_QUALITY]: 11, [ZC.BROTLI_PARAM_LGWIN]: 24, [ZC.BROTLI_PARAM_SIZE_HINT]: b.length } }, (e, x) => (e ? rej(e) : res(x))));
const run = (cmd, args) => new Promise((res) => { const ch = spawn(cmd, args, { stdio: 'inherit' }); ch.on('exit', (c) => res(c === 0)); ch.on('error', () => res(false)); });
export async function buildPfaedle(B, feeds, cc, pbf, prog = () => {}) {
  if (!pbf || !existsSync(pbf)) throw new Error('carte OpenStreetMap absente pour pfaedle');
  let bytes = 0, count = 0;
  for (const f of feeds) {
    if (!f.url) continue;
    prog(30, `pfaedle : ${f.name || f.id}`);
    const D = `/tmp/pfaedle-${cc}-${f.id}`; rmSync(D, { recursive: true, force: true }); mkdirSync(D, { recursive: true });
    const r = await fetch(f.url).catch(() => null);
    if (!r || !r.ok) { console.error(`pfaedle ${f.id} : téléchargement GTFS impossible`); continue; }
    writeFileSync(`${D}/feed.zip`, Buffer.from(await r.arrayBuffer()));
    const ok = await run('docker', ['run', '--rm', '-v', `${D}:/work`, '-v', `${pbf}:/work/map.osm.pbf:ro`, 'ghcr.io/ad-freiburg/pfaedle:latest', '-x', '/work/map.osm.pbf', '-i', '/work/feed.zip', '-o', '/work/out']);
    const shp = `${D}/out/shapes.txt`;
    if (!ok || !existsSync(shp)) { console.error(`pfaedle ${f.id} : aucun shapes.txt produit`); continue; }
    const raw = readFileSync(shp), br = await br11(raw);
    await B.put(`geo/${cc}/pfaedle/${f.id}/shapes.txt.br`, br, { httpMetadata: { contentType: 'text/plain; charset=utf-8', contentEncoding: 'br', cacheControl: 'no-cache' } });
    bytes += br.length; count++;
    console.log(`pfaedle ${f.id} : shapes.txt ${raw.length} octets → Brotli 11 : ${br.length} octets`);
    rmSync(D, { recursive: true, force: true });
  }
  return { bytes, count };
}
