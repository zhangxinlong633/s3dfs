import { createServer } from 'node:http';
import { describe, expect, test } from 'bun:test';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { handleS3, type ListedObject, type S3Backend } from '../../api/src/s3/handle.ts';
import { MultipartUploads } from '../../api/src/s3/multipart.ts';
import { S3dfsClient } from '../src/client.ts';
import { loadConfig } from '../src/config.ts';
import { AgentMemory } from '../src/memory.ts';
import { S3dfsApiError } from '../src/errors.ts';
import { createS3dfsMcpServer } from '../src/server.ts';

function checksum(body: Buffer): number {
  let crc = 0;
  for (const byte of body) {
    crc = (crc + byte) >>> 0;
  }
  return crc;
}

class Mem implements S3Backend {
  private readonly buckets = new Map<string, number>();
  private readonly objects = new Map<string, { body: Buffer; mtimeMs: number }>();

  async createBucket(bucket: string): Promise<void> {
    if (!this.buckets.has(bucket)) {
      this.buckets.set(bucket, Date.parse('2026-11-29T00:00:00Z'));
    }
  }

  async bucketExists(bucket: string): Promise<boolean> {
    return this.buckets.has(bucket);
  }

  async deleteBucket(): Promise<'ok' | 'missing' | 'notempty'> {
    return 'ok';
  }

  async listBuckets(): Promise<{ name: string; mtimeMs: number }[]> {
    return [...this.buckets.entries()].map(([name, mtimeMs]) => ({ name, mtimeMs }));
  }

  async list(bucket: string, prefix: string, startAfter: string | undefined, maxKeys: number): Promise<{ truncated: boolean; objects: ListedObject[]; prefixes: string[] }> {
    const objects = [...this.objects.entries()]
      .filter(([key]) => key.startsWith(`${bucket}/`))
      .map(([key, value]) => ({
        key: key.slice(bucket.length + 1),
        size: value.body.length,
        crc: checksum(value.body),
        mtimeMs: value.mtimeMs,
      }))
      .filter((object) => object.key.startsWith(prefix) && (!startAfter || object.key > startAfter))
      .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    return { truncated: objects.length > maxKeys, objects: objects.slice(0, maxKeys), prefixes: [] };
  }

  async put(bucket: string, key: string, value: Buffer): Promise<void> {
    await this.createBucket(bucket);
    this.objects.set(`${bucket}/${key}`, { body: Buffer.from(value), mtimeMs: Date.parse('2026-11-29T00:00:00Z') });
  }

  async head(bucket: string, key: string) {
    const value = this.objects.get(`${bucket}/${key}`);
    if (!value) {
      return null;
    }
    return { size: value.body.length, crc: checksum(value.body), mtimeMs: value.mtimeMs, compressType: 'none' as const };
  }

  async get(bucket: string, key: string) {
    const meta = await this.head(bucket, key);
    const value = this.objects.get(`${bucket}/${key}`);
    if (!meta || !value) {
      return null;
    }
    return { ...meta, value: value.body };
  }

  async getRange(bucket: string, key: string, start: number, end: number) {
    const got = await this.get(bucket, key);
    if (!got) {
      return null;
    }
    const value = got.value.subarray(start, end + 1);
    return { ...got, value, size: value.length, totalSize: got.size };
  }

  async delete(bucket: string, key: string): Promise<boolean> {
    return this.objects.delete(`${bucket}/${key}`);
  }
}

function listen(backend: Mem): Promise<{ url: string; close: () => Promise<void> }> {
  const uploads = new MultipartUploads();
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(Buffer.from(chunk));
    }
    const host = req.headers.host ?? '127.0.0.1';
    const url = new URL(req.url ?? '/', `http://${host}`);
    const out = await handleS3(
      {
        method: req.method ?? 'GET',
        path: url.pathname,
        query: url.searchParams,
        headers: req.headers,
        body: Buffer.concat(chunks),
        host,
      },
      backend,
      uploads,
      { credentials: { accessKeyId: 'AKID', secretAccessKey: 'secret' } },
    );
    res.writeHead(out.status, out.headers);
    res.end(out.body);
  });
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      const port = typeof address === 'object' && address ? address.port : 0;
      resolve({
        url: `http://127.0.0.1:${port}`,
        close: () => new Promise((done, fail) => {
          server.close((err) => (err ? fail(err) : done()));
        }),
      });
    });
  });
}

function textOf(result: { content: unknown }): string {
  const content = result.content as { type: string; text?: string }[];
  return content.find((item) => item.type === 'text')?.text ?? '';
}

describe('agent memory', () => {
  test('defaults the memory bucket and namespace', () => {
    const loaded = loadConfig({});
    expect(loaded.memoryBucket).toBe('agent-memory');
    expect(loaded.memoryNamespace).toBe('default');
    expect(() => loadConfig({ S3DFS_MEMORY_NAMESPACE: '../secret' })).toThrow(/namespace/);
  });

  test('notes round-trip through handleS3 and a query returns only the matching text', async () => {
    const api = await listen(new Mem());
    const gets: string[] = [];
    const fetchImpl: typeof fetch = async (input, init) => {
      if ((init?.method ?? 'GET') === 'GET') {
        gets.push(new URL(String(input)).pathname);
      }
      return fetch(input, init);
    };
    const client = new S3dfsClient(loadConfig({
      S3DFS_API_URL: api.url,
      S3DFS_ACCESS_KEY: 'AKID',
      S3DFS_SECRET_KEY: 'secret',
      S3DFS_MEMORY_BUCKET: 'agent-memory',
    }), fetchImpl);
    const now = () => new Date('2026-11-29T01:02:03.000Z');
    const memory = new AgentMemory(client, 'agent-memory', 'default', now);
    const mcp = createS3dfsMcpServer(client, { bucket: 'agent-memory', namespace: 'default', now });
    const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
    const agent = new Client({ name: 'memory', version: '0' });
    await mcp.connect(serverTransport);
    await agent.connect(clientTransport);
    try {
      const names = (await agent.listTools()).tools.map((tool) => tool.name);
      expect(names).toContain('agent_brief');
      expect(names).toContain('memory_write');
      expect(names).toContain('memory_search');
      await agent.callTool({
        name: 'memory_write',
        arguments: { key: 'drink', text: 'Ada prefers tea', tags: ['taste'] },
      });
      await memory.write({ namespace: 'ada', key: 'city', text: 'Ada lives in Hangzhou' });
      await memory.write({ namespace: 'ada', key: 'food', text: 'Ada eats noodles' });
      const recalled = await agent.callTool({ name: 'memory_read', arguments: { key: 'drink' } });
      expect(textOf(recalled)).toContain('Ada prefers tea');
      gets.length = 0;
      const found = await memory.search({ namespace: 'ada', query: 'hangzhou' });
      expect(found.memories.map((item) => item.key)).toEqual(['city']);
      expect(found.memories[0]?.text).toContain('Hangzhou');
      expect(found.truncated).toBe(false);
      expect(gets).toEqual(['/agent-memory/ada/_catalog']);
      const brief = await memory.brief('ada');
      expect(brief.memories.map((item) => item.key)).toEqual(['food', 'city']);
      expect(typeof brief.health).toBe('object');
      const missed = await memory.read({ namespace: 'ada', key: 'missing' });
      expect(missed).toEqual({ found: false, namespace: 'ada', key: 'missing' });
      const forgotten = await agent.callTool({ name: 'memory_delete', arguments: { key: 'drink' } });
      expect(textOf(forgotten)).toContain('"deleted": true');
      const gone = await memory.read({ key: 'drink' });
      expect(gone).toMatchObject({ found: false, key: 'drink' });
      const page = await agent.readResource({ uri: 's3dfs://memory/ada' });
      expect(page.contents[0]?.text).toContain('Hangzhou');
    } finally {
      await agent.close();
      await mcp.close();
      await api.close();
    }
  });

  test('rejects a namespace that would escape the memory prefix', async () => {
    let called = false;
    const client = new S3dfsClient(loadConfig({ S3DFS_API_URL: 'http://127.0.0.1:9' }), async () => {
      called = true;
      return new Response('');
    });
    const memory = new AgentMemory(client, 'agent-memory', 'default');
    await expect(memory.write({ namespace: '../_s3dfs', key: 'flush', text: 'no' })).rejects.toBeInstanceOf(S3dfsApiError);
    await expect(memory.write({ key: '_catalog', text: 'no' })).rejects.toBeInstanceOf(S3dfsApiError);
    expect(called).toBe(false);
  });
});
