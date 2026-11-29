import { Store } from '../dist/index.js';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's3dfs-scan-yield-'));
const store = Store.open({ dataDir: dir, fsyncOnFlush: false, writeThreads: 1, blockSize: 8 * 1024 * 1024 });
const n = 8000;
for (let i = 0; i < n; i += 1) {
  store.put(`k-${i}`, Buffer.from('x'));
}
store.sync();

const started = Date.now();
const rows = store.scan();
const scanMs = Date.now() - started;
if (rows.length !== n) {
  throw new Error(`scan returned ${rows.length}, want ${n}`);
}
if (scanMs > 1500) {
  throw new Error(`scan of ${n} records took ${scanMs}ms`);
}

if (typeof store.scanAsync !== 'function') {
  throw new Error('scanAsync is missing');
}
let statsMs = -1;
const pending = store.scanAsync();
const statsStarted = Date.now();
const stats = store.stats();
statsMs = Date.now() - statsStarted;
const again = await pending;
if (!stats || stats.objects < 0) {
  throw new Error('stats failed during scan');
}
if (again.length !== n) {
  throw new Error(`scanAsync returned ${again.length}, want ${n}`);
}
if (statsMs > 200) {
  throw new Error(`stats during scan took ${statsMs}ms`);
}
store.close();
console.log(`scan ${scanMs}ms stats-during ${statsMs}ms`);
