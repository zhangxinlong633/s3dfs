import { createServer } from 'node:http';
import { describe, expect, test } from 'bun:test';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { handleS3, type ListedObject, type S3Backend } from '../../api/src/s3/handle.ts';
import { MultipartUploads } from '../../api/src/s3/multipart.ts';
import { MemoryObjectMeta } from '../../api/src/s3/product.ts';
import { S3dfsClient } from '../src/client.ts';
import { loadConfig } from '../src/config.ts';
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
      this.buckets.set(bucket, Date.parse('2026-11-20T00:00:00Z'));
    }
  }

  async bucketExists(bucket: string): Promise<boolean> {
    return this.buckets.has(bucket);
  }

  async deleteBucket(bucket: string): Promise<'ok' | 'missing' | 'notempty'> {
    if (!this.buckets.has(bucket)) {
      return 'missing';
    }
    if ([...this.objects.keys()].some((key) => key.startsWith(`${bucket}/`))) {
      return 'notempty';
    }
    this.buckets.delete(bucket);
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
    this.objects.set(`${bucket}/${key}`, { body: Buffer.from(value), mtimeMs: Date.parse('2026-11-20T00:00:00Z') });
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
  const meta = new MemoryObjectMeta();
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
      { credentials: { accessKeyId: 'AKID', secretAccessKey: 'secret' }, meta },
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

describe('MCP client against handleS3', () => {
  test('signed bucket and object calls round-trip through the real S3 handler', async () => {
    const api = await listen(new Mem());
    const client = new S3dfsClient(loadConfig({
      S3DFS_API_URL: api.url,
      S3DFS_ACCESS_KEY: 'AKID',
      S3DFS_SECRET_KEY: 'secret',
    }));
    try {
      expect((await client.createBucket('logs')).httpStatus).toBe(200);
      expect(await client.listBuckets()).toEqual([{ name: 'logs', created: '2026-11-20T00:00:00.000Z' }]);
      await client.putObject({ bucket: 'logs', key: 'dir/a b.txt', text: 'hello', metadata: { origin: 'mcp' } });
      const got = await client.getObject('logs', 'dir/a b.txt');
      expect(got.encoding).toBe('utf8');
      expect(got.text).toBe('hello');
      expect(got.metadata.origin).toBe('mcp');
      const page = await client.listObjects({ bucket: 'logs', prefix: 'dir/' });
      expect(page.objects.map((object) => object.key)).toEqual(['dir/a b.txt']);
      const copied = await client.copyObject({ sourceBucket: 'logs', sourceKey: 'dir/a b.txt', bucket: 'logs', key: 'dir/c.txt' });
      expect(copied.etag.length).toBeGreaterThan(0);
      expect((await client.getObject('logs', 'dir/c.txt')).text).toBe('hello');
      const removed = await client.deleteObjects('logs', ['dir/a b.txt', 'dir/c.txt']);
      expect(removed.deleted.sort()).toEqual(['dir/a b.txt', 'dir/c.txt']);
      expect((await client.deleteBucket('logs')).httpStatus).toBe(204);
      await expect(client.headObject('logs', 'dir/c.txt')).rejects.toThrow(/404/);

      const mcp = createS3dfsMcpServer(client);
      const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
      const agent = new Client({ name: 'roundtrip', version: '0' });
      await mcp.connect(serverTransport);
      await agent.connect(clientTransport);
      try {
        await agent.callTool({ name: 'create_bucket', arguments: { bucket: 'notes' } });
        const put = await agent.callTool({ name: 'put_object', arguments: { bucket: 'notes', key: 'a.txt', text: 'from-mcp' } });
        expect(JSON.stringify(put)).toContain('crc32');
        const got = await agent.callTool({ name: 'get_object', arguments: { bucket: 'notes', key: 'a.txt' } });
        expect(JSON.stringify(got)).toContain('from-mcp');
      } finally {
        await agent.close();
        await mcp.close();
      }
    } finally {
      await api.close();
    }
  });

  test('an unsigned call is rejected when the API has keys', async () => {
    const api = await listen(new Mem());
    const client = new S3dfsClient(loadConfig({ S3DFS_API_URL: api.url }));
    try {
      await expect(client.listBuckets()).rejects.toThrow(/AccessDenied|Missing Authentication/);
    } finally {
      await api.close();
    }
  });
});
