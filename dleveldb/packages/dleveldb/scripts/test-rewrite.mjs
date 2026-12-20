/**
 * 同一毫秒里先删再写，新值必须还能读到，跟随者也要看到新值。
 * 补齐副本时会这样改对象位置；墓碑若盖住新位置，对象就丢了。
 */
import os from 'node:os';
import path from 'node:path';
import fs from 'node:fs';
import { DLevelDB, loadConfig, listenLink } from '../src/index.ts';

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dleveldb-rewrite-'));
const a = await DLevelDB.open(loadConfig({}, {
  dataDir: path.join(dir, 'a'),
  nodeId: 'rewriteA',
  advertiseAddr: '127.0.0.1:19991',
  peers: [],
  vnodeCount: 1,
  replicas: 2,
  writeQuorum: 2,
  sync: true,
  rpcTimeoutMs: 400,
}));
const linkA = await listenLink(a);
const b = await DLevelDB.open(loadConfig({}, {
  dataDir: path.join(dir, 'b'),
  nodeId: 'rewriteB',
  advertiseAddr: '127.0.0.1:19992',
  peers: ['127.0.0.1:19991'],
  vnodeCount: 1,
  replicas: 2,
  writeQuorum: 2,
  sync: true,
  rpcTimeoutMs: 400,
}));
const linkB = await listenLink(b);
const deadline = Date.now() + 5000;
while (Date.now() < deadline && (a.ring.physicalNodeCount() < 2 || b.ring.physicalNodeCount() < 2)) {
  await new Promise((resolve) => setTimeout(resolve, 50));
}
assert(a.ring.physicalNodeCount() === 2, 'ring did not form');

try {
  for (let i = 0; i < 40; i += 1) {
    const key = `rewrite/${i}`;
    await a.put(key, Buffer.from('one'));
    await a.delete(key);
    await a.put(key, Buffer.from('two'));
    assert((await a.get(key))?.value.toString() === 'two', `primary lost ${key}`);
    const copied = Date.now() + 2000;
    while (Date.now() < copied && (await b.get(key))?.value.toString() !== 'two') {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    assert((await b.get(key))?.value.toString() === 'two', `follower lost ${key}`);
  }
  console.log('ok rewrite');
} finally {
  await linkA.close();
  await linkB.close();
  await a.close();
  await b.close();
  fs.rmSync(dir, { recursive: true, force: true });
}
