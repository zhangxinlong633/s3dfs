import { describe, expect, test } from 'bun:test';
import { crc32 } from '../src/compress.ts';
import { ObjectCluster } from '../src/cluster.ts';
import { NodeRegistry } from '../src/registry.ts';
import type { ScanResult } from '../src/kv-client.ts';

class MemIndex {
  readonly endpoints = ['http://mem'];
  readonly map = new Map<string, Buffer>();

  async put(key: string, value: Buffer): Promise<void> {
    this.map.set(key, Buffer.from(value));
  }
  async get(key: string) {
    const value = this.map.get(key);
    return value ? { key, value, size: value.length, crc: 0, mtimeMs: 1 } : null;
  }
  async head(key: string) {
    const value = this.map.get(key);
    return value ? { size: value.length, crc: 0, mtimeMs: 1 } : null;
  }
  async delete(key: string): Promise<boolean> {
    return this.map.delete(key);
  }
  async scan(opts: { prefix?: string; startAfter?: string; maxKeys?: number } = {}): Promise<ScanResult> {
    const prefix = opts.prefix ?? '';
    let keys = [...this.map.keys()].filter((key) => key.startsWith(prefix)).sort();
    if (opts.startAfter) {
      keys = keys.filter((key) => key > opts.startAfter!);
    }
    const max = opts.maxKeys ?? keys.length;
    const page = keys.slice(0, max);
    return {
      truncated: keys.length > max,
      objects: page.map((key) => ({ key, size: this.map.get(key)!.length, crc: 0, mtimeMs: 1 })),
    };
  }
  async ping(): Promise<boolean> {
    return true;
  }
}

function nodes() {
  return [
    { nodeId: 'a', address: '10.0.0.1:9100', zone: 'z1' },
    { nodeId: 'b', address: '10.0.0.2:9100', zone: 'z2' },
  ];
}

/**
 * Block mock. A tombstone names the recId it observed. A newer live rec on that
 * node refuses the tombstone. A get/head whose locator recId is not the live one
 * is a missing copy.
 */
function open() {
  const kv = new MemIndex();
  const registry = new NodeRegistry(kv as unknown as import('../src/kv-client.ts').IndexClient, nodes());
  const cluster = new ObjectCluster(kv as unknown as import('../src/kv-client.ts').IndexClient, registry, 2, 'none');
  const bodies = new Map<string, Buffer>();
  const liveRec = new Map<string, number>();
  let seq = 10;
  const previous = globalThis.fetch;
  globalThis.fetch = (async (url: string | URL, init?: RequestInit) => {
    const u = String(url);
    const parsed = new URL(u);
    const address = parsed.host;
    const headers = (init?.headers ?? {}) as Record<string, string>;
    const blockKey = decodeURIComponent(headers['x-s3dfs-key'] ?? parsed.searchParams.get('key') ?? '');
    const slot = `${address}|${blockKey}`;
    if (u.includes('/_s3dfs/block/put')) {
      const recId = ++seq;
      liveRec.set(slot, recId);
      bodies.set(slot, Buffer.from((init?.body as Uint8Array | undefined) ?? Buffer.alloc(0)));
      return new Response(JSON.stringify({
        chained: false,
        crc: 0,
        mtimeMs: 1,
        size: bodies.get(slot)!.length,
        generation: 1,
        extentCount: 1,
        recId,
      }), { status: 200 });
    }
    if (u.includes('/_s3dfs/block/delete')) {
      const body = JSON.parse(Buffer.from((init?.body as Uint8Array | undefined) ?? Buffer.from('{}')).toString('utf8')) as {
        key?: string;
        recId?: number;
      };
      const current = liveRec.get(slot);
      if (body.recId !== undefined && current !== undefined && body.recId !== current) {
        return new Response(JSON.stringify({ error: 'recId mismatch' }), { status: 409 });
      }
      bodies.delete(slot);
      liveRec.delete(slot);
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    }
    if (u.includes('/_s3dfs/block/get') || u.includes('/_s3dfs/block/head')) {
      const locator = headers['x-s3dfs-locator']
        ? (JSON.parse(decodeURIComponent(headers['x-s3dfs-locator'])) as { recId?: number })
        : {};
      const current = liveRec.get(slot);
      const stored = bodies.get(slot);
      if (!stored || current === undefined || (locator.recId !== undefined && locator.recId !== current)) {
        return new Response('missing', { status: 404 });
      }
      if (u.includes('/head')) {
        return new Response(JSON.stringify({ size: stored.length, crc: 0, mtimeMs: 1 }), { status: 200 });
      }
      return new Response(stored, { status: 200 });
    }
    if (u.endsWith('/health')) {
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    }
    return new Response('no', { status: 500 });
  }) as typeof fetch;
  return {
    kv,
    cluster,
    bodies,
    liveRec,
    restore: () => {
      globalThis.fetch = previous;
    },
  };
}

describe('index entries whose block copies are gone', () => {
  test('a key is not listed and get is empty when every replica is missing', async () => {
    const box = open();
    try {
      await box.cluster.put('stardust', 'queue/job_mx3956xk_f925793f', Buffer.from('job'));
      expect((await box.cluster.list('stardust', 'queue/')).objects.map((obj) => obj.key)).toEqual([
        'queue/job_mx3956xk_f925793f',
      ]);
      box.bodies.clear();
      box.liveRec.clear();
      const listed = await box.cluster.list('stardust', 'queue/');
      expect(listed.objects).toEqual([]);
      expect(await box.cluster.get('stardust', 'queue/job_mx3956xk_f925793f')).toBeNull();
      expect(box.kv.map.has('stardust/queue/job_mx3956xk_f925793f')).toBe(false);
      expect(await box.cluster.lostKeys()).toContain('stardust/queue/job_mx3956xk_f925793f');
    } finally {
      box.restore();
    }
  });

  test('a delete that observed an older recId does not drop the newer put', async () => {
    const box = open();
    try {
      await box.cluster.put('stardust', 'queue/job', Buffer.from('old'));
      const original = box.kv.get.bind(box.kv);
      const oldPrimary = await original('stardust/queue/job');
      const oldReplica = await original('stardust/queue/job:1');
      let reads = 0;
      box.kv.get = async (key: string) => {
        if (key === 'stardust/queue/job' || key === 'stardust/queue/job:1') {
          reads += 1;
          if (reads === 2) {
            for (const indexKey of ['stardust/queue/job', 'stardust/queue/job:1']) {
              const raw = box.kv.map.get(indexKey);
              if (!raw) {
                continue;
              }
              const loc = JSON.parse(raw.toString('utf8')) as { address: string };
              const recId = (box.liveRec.get(`${loc.address}|stardust/queue/job`) ?? 0) + 100;
              const body = Buffer.from('newer');
              box.liveRec.set(`${loc.address}|stardust/queue/job`, recId);
              box.bodies.set(`${loc.address}|stardust/queue/job`, body);
              box.kv.map.set(
                indexKey,
                Buffer.from(
                  JSON.stringify({
                    ...JSON.parse(raw.toString('utf8')),
                    recId,
                    size: body.length,
                    storedSize: body.length,
                    crc: crc32(body),
                  }),
                ),
              );
            }
          }
          if (reads <= 2) {
            return key.endsWith(':1') ? oldReplica : oldPrimary;
          }
        }
        return original(key);
      };
      expect(await box.cluster.delete('stardust', 'queue/job')).toBe(true);
      expect((await box.cluster.get('stardust', 'queue/job'))?.value.toString('utf8')).toBe('newer');
      expect((await box.cluster.list('stardust', 'queue/')).objects.map((obj) => obj.key)).toEqual(['queue/job']);
    } finally {
      box.restore();
    }
  });

  test('a block that is down is still listed, and get stays unavailable', async () => {
    const box = open();
    try {
      await box.cluster.put('stardust', 'queue/job', Buffer.from('job'));
      const previous = globalThis.fetch;
      globalThis.fetch = (async (url: string | URL, init?: RequestInit) => {
        const u = String(url);
        if (u.includes('/_s3dfs/block/')) {
          return new Response('down', { status: 500 });
        }
        return previous(url, init);
      }) as typeof fetch;
      const listed = await box.cluster.list('stardust', 'queue/');
      expect(listed.objects.map((obj) => obj.key)).toEqual(['queue/job']);
      await expect(box.cluster.get('stardust', 'queue/job')).rejects.toThrow(/all data replicas failed/);
      expect(box.kv.map.has('stardust/queue/job')).toBe(true);
    } finally {
      box.restore();
    }
  });
});
