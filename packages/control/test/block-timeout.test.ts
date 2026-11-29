import { createServer } from 'node:net';
import { describe, expect, test } from 'bun:test';
import { blockGet } from '../src/block-client.ts';

describe('block reads', () => {
  test('stops waiting when a block accepts the socket and never answers', async () => {
    const server = createServer(() => undefined);
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', () => resolve()));
    const address = server.address();
    if (!address || typeof address === 'string') {
      throw new Error('expected a tcp port');
    }
    const started = Date.now();
    try {
      await expect(
        blockGet(
          `127.0.0.1:${address.port}`,
          'logs/a.txt',
          { chained: false, crc: 1, mtimeMs: 1, size: 1, generation: 1, extentCount: 1, recId: 1 },
          undefined,
          80,
        ),
      ).rejects.toThrow(/timed out/);
      expect(Date.now() - started).toBeLessThan(500);
    } finally {
      server.close();
    }
  });
});
