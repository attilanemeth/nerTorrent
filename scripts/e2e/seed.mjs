// Adds every generated torrent to the seeder and caps its upload, so downloads stay visible a while.
import fs from 'node:fs';
import path from 'node:path';
import { seeder, TORRENTS, WORK } from './lib.mjs';

for (const f of fs.readdirSync(TORRENTS)) {
  const metainfo = fs.readFileSync(path.join(TORRENTS, f)).toString('base64');
  const r = await seeder({ method: 'torrent-add', arguments: { metainfo, 'download-dir': path.join(WORK, 'data') } });
  if (r.result !== 'success') throw new Error(`seed ${f}: ${r.result}`);
}
await seeder({ method: 'session-set', arguments: { 'speed-limit-up': 4000, 'speed-limit-up-enabled': true } });
for (let i = 0; i < 100; i++) {
  const r = await seeder({ method: 'torrent-get', arguments: { fields: ['percentDone', 'status'] } });
  if (r.arguments.torrents.every((t) => t.percentDone === 1 && t.status === 6)) { console.log('e2e: seeder ready'); process.exit(0); }
  await new Promise((ok) => setTimeout(ok, 200));
}
throw new Error('seeder did not finish checking');
