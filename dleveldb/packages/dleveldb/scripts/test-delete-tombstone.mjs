/**
 * 删除要留下比旧值更新的墓碑。落后副本上的旧值，以及按 mtime 补齐的修复，
 * 都不能把已经删掉的 key 再写回索引。否则对象列表会重新出现，而块上的正文已经没了。
 */
import os from 'node:os';
import path from 'node:path';
import fs from 'node:fs';
import { DLevelDB, loadConfig, listenLink } from '../src/index.ts';

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dleveldb-delete-tombstone-'));

const a = await DLevelDB.open(loadConfig({}, {
  dataDir: path.join(dir, 'a'),
  nodeId: 'tombA',
  advertiseAddr: '127.0.0.1:19971',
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
  nodeId: 'tombB',
  advertiseAddr: '127.0.0.1:19972',
  peers: ['127.0.0.1:19971'],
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

let key = '';
for (let i = 0; i < 64; i += 1) {
  const candidate = `queue/job-${i}`;
  if (a.lookup(candidate).primary?.nodeId === 'tombA') {
    key = candidate;
    break;
  }
}
assert(key, 'no key owned by A');
const owner = a.lookup(key).primary.id;

await a.put(key, Buffer.from('job'));
const copied = Date.now() + 2000;
while (Date.now() < copied && (await b.localReplicaGet(key, owner)) === null) {
  await new Promise((resolve) => setTimeout(resolve, 20));
}
assert(await b.localReplicaGet(key, owner), 'follower should store the put before delete');
assert((await a.get(key))?.value.toString() === 'job', 'put should be readable');
assert(await a.delete(key) === true, 'delete of a live key');
assert(await a.get(key) === null, 'deleted key must not be readable');
assert(await b.get(key) === null, 'follower must observe the delete');
const listed = (await a.scan({ prefix: 'queue/', maxKeys: 100 })).objects.map((obj) => obj.key);
assert(!listed.includes(key), 'deleted key must not be listed');

await b.replicateLocalPut(owner, key, Buffer.from('job'), 1);
assert(await b.get(key) === null, 'an older replica value must not undo the delete');
assert(await a.get(key) === null, 'the primary keeps the delete when a follower replays an older value');

await a.put(key, Buffer.from('again'));
assert((await a.get(key))?.value.toString() === 'again', 'a later put must replace the tombstone');
assert((await a.scan({ prefix: 'queue/', maxKeys: 100 })).objects.some((obj) => obj.key === key), 'the later put is listable');

const staleA = await DLevelDB.open(loadConfig({}, {
  dataDir: path.join(dir, 'stale-a'),
  nodeId: 'staleA',
  advertiseAddr: '127.0.0.1:19973',
  peers: [],
  vnodeCount: 1,
  replicas: 2,
  writeQuorum: 1,
  sync: true,
  rpcTimeoutMs: 400,
}));
const staleLinkA = await listenLink(staleA);
const staleB = await DLevelDB.open(loadConfig({}, {
  dataDir: path.join(dir, 'stale-b'),
  nodeId: 'staleB',
  advertiseAddr: '127.0.0.1:19974',
  peers: ['127.0.0.1:19973'],
  vnodeCount: 1,
  replicas: 2,
  writeQuorum: 1,
  sync: true,
  rpcTimeoutMs: 400,
}));
let staleLinkB = await listenLink(staleB);
const staleDeadline = Date.now() + 5000;
while (Date.now() < staleDeadline && staleA.ring.physicalNodeCount() < 2) {
  await new Promise((resolve) => setTimeout(resolve, 50));
}
let staleKey = '';
for (let i = 0; i < 64; i += 1) {
  const candidate = `bench/obj-${i}`;
  if (staleA.lookup(candidate).primary?.nodeId === 'staleA') {
    staleKey = candidate;
    break;
  }
}
assert(staleKey, 'no key owned by staleA');
const staleOwner = staleA.lookup(staleKey).primary.id;
await staleA.put(staleKey, Buffer.from('bench'));
const staleCopied = Date.now() + 2000;
while (Date.now() < staleCopied && (await staleB.localReplicaGet(staleKey, staleOwner)) === null) {
  await new Promise((resolve) => setTimeout(resolve, 20));
}
assert(await staleB.localReplicaGet(staleKey, staleOwner), 'stale follower stored the put');
assert(await staleA.replicateLocalDelete(staleOwner, staleKey, Date.now()) === true, 'primary records the delete');
await staleA.repairOnJoin();
assert(await staleA.get(staleKey) === null, 'repair must not copy a deleted key back onto the primary');
assert(!(await staleA.scan({ prefix: 'bench/', maxKeys: 100 })).objects.some((obj) => obj.key === staleKey), 'deleted key stays unlistable after repair');
await staleB.repairOnJoin();
assert(await staleB.get(staleKey) === null, 'repair must bury a stale copy when the peer has a newer delete');
staleLinkA.close();
staleLinkB.close();
await staleA.close();
await staleB.close();

console.log('ok delete-tombstone');
} finally {
  linkA.close();
  linkB.close();
  await a.close();
  await b.close();
}
