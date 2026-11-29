import { expect, test } from 'bun:test';
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { Store } from '../src/index.ts';

test('block bytes live in one device file and survive reopen', () => {
  const dir = mkdtempSync(path.join(tmpdir(), 's3dfs-dev-blk-'));
  const device = path.join(dir, 'disk');
  const blockSize = 1024 * 1024;
  const deviceBytes = 4 * blockSize;
  const payload = Buffer.from('device-block-ok');
  try {
    const store = Store.open({
      dataDir: dir,
      blockSize,
      bufferSize: 64 * 1024,
      fsyncOnFlush: true,
      writeBlocks: 1,
      device,
      deviceBytes,
      deviceFormat: true,
    });
    const loc = store.put('obj', payload);
    const drop = store.put('gone', Buffer.from('drop-me'));
    expect(loc.recId > 0).toBe(true);
    expect(store.get('obj', loc).value.equals(payload)).toBe(true);
    store.tombstone('gone');
    store.compact();
    expect(store.get('obj', loc).value.equals(payload)).toBe(true);
    expect(store.get('gone', drop)).toBe(null);
    store.close();

    const names = readdirSync(path.join(dir, 'blocks'));
    expect(names.some((name) => name.endsWith('.blk'))).toBe(false);
    expect(statSync(device).size).toBe(deviceBytes);
    expect(readFileSync(device).includes(payload)).toBe(true);

    const again = Store.open({
      dataDir: dir,
      blockSize,
      bufferSize: 64 * 1024,
      fsyncOnFlush: true,
      writeBlocks: 1,
      device,
    });
    expect(again.get('obj', loc).value.equals(payload)).toBe(true);
    again.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
