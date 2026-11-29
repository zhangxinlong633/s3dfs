import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { describe, expect, test } from 'bun:test';
import type { KvIndex } from '../src/kv-client.ts';
import { NodeRegistry } from '../src/registry.ts';

describe('block health', () => {
  test('checks every node at the same time', async () => {
    const listen = (delayMs: number) =>
      new Promise<ReturnType<typeof createServer>>((resolve) => {
        const server = createServer((_req, res) => {
          setTimeout(() => {
            res.setHeader('content-type', 'application/json');
            res.end(JSON.stringify({ ok: true }));
          }, delayMs);
        });
        server.listen(0, '127.0.0.1', () => resolve(server));
      });
    const first = await listen(200);
    const second = await listen(200);
    const ports = [first, second].map((server) => (server.address() as AddressInfo).port);
    const kv = {
      endpoints: ['http://mem'],
      async put() {},
      async get() {
        return null;
      },
      async head() {
        return null;
      },
      async delete() {
        return false;
      },
      async scan() {
        return { truncated: false, objects: [] };
      },
      async ping() {
        return true;
      },
    };
    const registry = new NodeRegistry(kv as unknown as KvIndex, [
      { nodeId: 'a', address: `127.0.0.1:${ports[0]}`, zone: 'z1' },
      { nodeId: 'b', address: `127.0.0.1:${ports[1]}`, zone: 'z2' },
    ]);
    const started = Date.now();
    try {
      const health = await registry.checkAll();
      expect(health).toHaveLength(2);
      expect(Date.now() - started).toBeLessThan(350);
    } finally {
      first.close();
      second.close();
    }
  });
});
