/**
 * 删除和写入用同一套法定人数。对方索引不在时，W=1 的删除要马上返回。
 * W 要求另一份时，对端不在则删除失败，不能当成已经删掉。
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DLevelDB, loadConfig, listenLink } from '../src/index.ts';

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dleveldb-delete-quorum-'));

async function pair(name, replicas, writeQuorum, portA, portB) {
  const a = await DLevelDB.open(loadConfig({}, {
    dataDir: path.join(dir, `${name}-a`),
    nodeId: `${name}A`,
    advertiseAddr: `127.0.0.1:${portA}`,
    peers: [],
    vnodeCount: 1,
    replicas,
    writeQuorum,
    sync: true,
    rpcTimeoutMs: 400,
  }));
  const linkA = await listenLink(a);
  const b = await DLevelDB.open(loadConfig({}, {
    dataDir: path.join(dir, `${name}-b`),
    nodeId: `${name}B`,
    advertiseAddr: `127.0.0.1:${portB}`,
    peers: [`127.0.0.1:${portA}`],
    vnodeCount: 1,
    replicas,
    writeQuorum,
    sync: true,
    rpcTimeoutMs: 400,
  }));
  const linkB = await listenLink(b);
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline && (a.ring.physicalNodeCount() < 2 || b.ring.physicalNodeCount() < 2)) {
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  assert(a.ring.physicalNodeCount() === 2, `${name} ring`);
  let key = '';
  for (let i = 0; i < 64; i += 1) {
    const candidate = `${name}-${i}`;
    if (a.lookup(candidate).primary?.nodeId === `${name}A`) {
      key = candidate;
      break;
    }
  }
  assert(key, `${name} key owned by A`);
  return { a, b, linkA, linkB, key };
}

const loose = await pair('loose', 2, 1, 19841, 19842);
await loose.a.put(loose.key, Buffer.from('keep'));
loose.linkB.closeAllConnections?.();
loose.linkB.unref?.();
loose.linkB.close();
await new Promise((resolve) => setTimeout(resolve, 50));
const started = Date.now();
await loose.a.delete(loose.key);
const elapsed = Date.now() - started;
assert(elapsed < 300, `W=1 delete waited ${elapsed}ms for the other index`);
const gone = await loose.a.get(loose.key);
assert(gone === null, 'W=1 delete must remove the local copy without the other index');

const strict = await pair('strict', 2, 2, 19851, 19852);
await strict.a.put(strict.key, Buffer.from('keep'));
strict.linkB.closeAllConnections?.();
strict.linkB.unref?.();
strict.linkB.close();
await new Promise((resolve) => setTimeout(resolve, 50));
let failed = false;
try {
  await strict.a.delete(strict.key);
} catch (err) {
  failed = true;
  assert(String(err.message || err).includes('quorum'), `strict delete failed for another reason: ${err}`);
}
assert(failed, 'W=2 delete must fail when the other index is down');

console.log('ok delete-quorum');
process.exit(0);
