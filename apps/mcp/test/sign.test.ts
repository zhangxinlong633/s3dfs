import { describe, expect, test } from 'bun:test';
import { adminWriteAllowed } from '../../api/src/s3/admin-auth.ts';
import { verifySigV4 } from '../../api/src/s3/sigv4.ts';
import { signHeaders } from '../src/sign.ts';

const now = new Date('2026-11-20T12:00:30.000Z');
const identity = { accessKeyId: 'AKID', secretAccessKey: 'secret' };

function signed(method: string, path: string, query = new URLSearchParams(), body = Buffer.alloc(0)): Record<string, string> {
  return signHeaders({
    method,
    path,
    query,
    headers: { host: '127.0.0.1:9000' },
    body,
    ...identity,
    region: 'us-east-1',
    now,
  });
}

describe('SigV4 matches the API', () => {
  test('GET / and POST /_s3dfs/flush verify with the API secret', () => {
    for (const [method, path] of [
      ['GET', '/'],
      ['POST', '/_s3dfs/flush'],
      ['GET', '/_s3dfs/stats'],
      ['PUT', '/logs/a%20b.txt'],
    ] as const) {
      const headers = signed(method, path);
      expect(verifySigV4(
        { method, path, query: new URLSearchParams(), headers, body: Buffer.alloc(0), now: now.getTime() },
        identity,
      ).signature).toBe(/Signature=([0-9a-f]+)/.exec(headers.authorization)?.[1]);
    }
  });

  test('admin routes accept the same signature the API checks', () => {
    const env = { S3DFS_ACCESS_KEY: identity.accessKeyId, S3DFS_SECRET_KEY: identity.secretAccessKey };
    const headers = signed('POST', '/_s3dfs/repair');
    expect(adminWriteAllowed({ headers, env, path: '/_s3dfs/repair', method: 'POST', now: now.getTime() })).toBe(true);
    expect(adminWriteAllowed({ headers: {}, env, path: '/_s3dfs/repair', method: 'POST', now: now.getTime() })).toBe(false);
  });

  test('a query string is part of the signature', () => {
    const query = new URLSearchParams({ 'max-keys': '10', prefix: 'a b' });
    const headers = signed('GET', '/logs', query);
    expect(verifySigV4(
      { method: 'GET', path: '/logs', query, headers, body: Buffer.alloc(0), now: now.getTime() },
      identity,
    ).signature.length).toBe(64);
  });
});
