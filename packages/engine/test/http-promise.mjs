import { Store } from '../dist/index.js';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's3dfs-http-promise-'));
const store = Store.open({ dataDir: dir, fsyncOnFlush: false, writeThreads: 2 });
const port = store.serve('127.0.0.1', 0, (req) => {
  const url = new URL(req.url || '/', 'http://127.0.0.1');
  if (url.pathname === '/slow') {
    return new Promise((resolve) => {
      setTimeout(() => resolve({ status: 201, body: 'late', headers: { 'content-type': 'text/plain' } }), 300);
    });
  }
  return { status: 200, body: 'fast', headers: { 'content-type': 'text/plain' } };
});

const slow = fetch(`http://127.0.0.1:${port}/slow`);
const started = Date.now();
const fast = await fetch(`http://127.0.0.1:${port}/fast`);
const fastMs = Date.now() - started;
const fastBody = await fast.text();
const slowRes = await slow;
const slowBody = await slowRes.text();
store.close();

if (fast.status !== 200 || fastBody !== 'fast') {
  throw new Error(`fast ${fast.status} ${fastBody}`);
}
if (fastMs > 200) {
  throw new Error(`fast waited ${fastMs}ms behind the slow request`);
}
if (slowRes.status !== 201 || slowBody !== 'late') {
  throw new Error(`slow ${slowRes.status} ${slowBody}`);
}
console.log(`fast ${fastMs}ms slow ${slowRes.status}`);
