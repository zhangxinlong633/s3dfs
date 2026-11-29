import { Store } from '../dist/index.js';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's3dfs-stage-stop-'));
const store = Store.open({ dataDir: dir, fsyncOnFlush: false, writeThreads: 1 });
store.serveStages(
  { port: 0, backend: 1, netThreads: 1, blkThreads: 1, accessKey: 'a', secret: 'b' },
  () => undefined,
);
const started = Date.now();
store.close();
const ms = Date.now() - started;
if (ms > 2000) {
  throw new Error(`close took ${ms}ms`);
}
console.log(`closed in ${ms}ms`);
