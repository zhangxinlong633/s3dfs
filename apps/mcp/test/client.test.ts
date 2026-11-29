import { describe, expect, test } from 'bun:test';
import { loadConfig } from '../src/config.ts';
import { S3dfsClient } from '../src/client.ts';
import { S3dfsApiError } from '../src/errors.ts';

function config(overrides: Record<string, string> = {}) {
  return loadConfig({
    S3DFS_API_URL: 'http://127.0.0.1:9000',
    S3DFS_ACCESS_KEY: 'AKID',
    S3DFS_SECRET_KEY: 'secret',
    S3DFS_PATROL_TOKEN: 'patrol',
    S3DFS_REGION: 'us-east-1',
    ...overrides,
  });
}

function jsonResponse(status: number, body: unknown, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json', ...headers } });
}

describe('config', () => {
  test('defaults to stdio and the local API', () => {
    const loaded = loadConfig({});
    expect(loaded.transport).toBe('stdio');
    expect(loaded.apiUrl).toBe('http://127.0.0.1:9000');
    expect(loaded.mcpHost).toBe('127.0.0.1');
    expect(loaded.mcpPort).toBe(9011);
    expect(loaded.maxObjectBytes).toBe(1024 * 1024);
  });

  test('rejects a half-set key pair and a bad transport', () => {
    expect(() => loadConfig({ S3DFS_ACCESS_KEY: 'AKID' })).toThrow(/both/);
    expect(() => loadConfig({ S3DFS_MCP_TRANSPORT: 'sse' })).toThrow(/stdio or http/);
  });
});

describe('client', () => {
  test('signs object calls, sends the patrol token only on /_s3dfs/, and parses listings', async () => {
    const seen: { url: string; method: string; headers: Headers; body: string }[] = [];
    const fetchImpl: typeof fetch = async (input, init) => {
      const url = String(input);
      seen.push({
        url,
        method: init?.method ?? 'GET',
        headers: new Headers(init?.headers),
        body: typeof init?.body === 'string' ? init.body : '',
      });
      if (url.endsWith('/')) {
        return new Response('<ListAllMyBucketsResult><Buckets><Bucket><Name>logs</Name><CreationDate>2026-11-20T00:00:00.000Z</CreationDate></Bucket></Buckets></ListAllMyBucketsResult>');
      }
      return jsonResponse(200, { ok: true });
    };
    const client = new S3dfsClient(config(), fetchImpl);
    expect(await client.listBuckets()).toEqual([{ name: 'logs', created: '2026-11-20T00:00:00.000Z' }]);
    await client.stats();
    expect(seen[0]?.headers.get('authorization')).toContain('Credential=AKID/');
    expect(seen[0]?.headers.get('x-s3dfs-patrol-token')).toBeNull();
    expect(seen[1]?.url).toBe('http://127.0.0.1:9000/_s3dfs/stats');
    expect(seen[1]?.headers.get('x-s3dfs-patrol-token')).toBe('patrol');
    expect(seen[1]?.headers.get('authorization')).toContain('SignedHeaders=');
  });

  test('refuses a dot-segment key before any request', async () => {
    let called = false;
    const fetchImpl: typeof fetch = async () => {
      called = true;
      return new Response('');
    };
    const client = new S3dfsClient(config(), fetchImpl);
    await expect(client.putObject({ bucket: 'logs', key: '../_s3dfs/flush', text: 'x' })).rejects.toBeInstanceOf(S3dfsApiError);
    expect(called).toBe(false);
  });

  test('refuses an object over the MCP limit before upload', async () => {
    const client = new S3dfsClient(config({ S3DFS_MCP_MAX_OBJECT_BYTES: '4' }), async () => new Response(''));
    await expect(client.putObject({ bucket: 'logs', key: 'a.txt', text: 'hello' })).rejects.toThrow(/MCP accepts at most 4/);
  });

  test('keeps a 503 health body and surfaces an S3 error code', async () => {
    const fetchImpl: typeof fetch = async (input) => {
      const url = String(input);
      if (url.endsWith('/_s3dfs/health')) {
        return jsonResponse(503, { ok: false, lost: 1 });
      }
      return new Response('<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>', { status: 404, headers: { 'content-type': 'application/xml', 'x-amz-request-id': 'abc' } });
    };
    const client = new S3dfsClient(config(), fetchImpl);
    expect(await client.health()).toMatchObject({ httpStatus: 503, ok: false, lost: 1 });
    await expect(client.headObject('logs', 'missing.txt')).rejects.toThrow(/NoSuchKey/);
  });

  test('encodes a space in the key and puts the declared body', async () => {
    let captured = '';
    let method = '';
    const fetchImpl: typeof fetch = async (input, init) => {
      captured = String(input);
      method = init?.method ?? '';
      const body = init?.body instanceof Uint8Array ? Buffer.from(init.body).toString('utf8') : '';
      expect(body).toBe('hi there');
      return new Response('', { status: 200, headers: { etag: '"00000001"', 'x-s3dfs-etag-algorithm': 'crc32' } });
    };
    const client = new S3dfsClient(config(), fetchImpl);
    const head = await client.putObject({ bucket: 'logs', key: 'a b.txt', text: 'hi there', metadata: { Kind: 'note' } });
    expect(method).toBe('PUT');
    expect(captured).toBe('http://127.0.0.1:9000/logs/a%20b.txt');
    expect(head.etag).toBe('"00000001"');
  });
});
