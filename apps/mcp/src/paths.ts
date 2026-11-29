import { S3dfsApiError } from './errors.ts';
import { encodeRfc3986 } from './sign.ts';

const BUCKET = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/;
const NAMESPACE = /^[a-z0-9][a-z0-9-]{0,62}$/;

/** One path segment. A namespace cannot climb out of the memory prefix. */
export function assertNamespace(namespace: string): void {
  if (!NAMESPACE.test(namespace)) {
    throw new S3dfsApiError(400, 'InvalidArgument', 'Memory namespace must be lowercase letters, digits, and hyphens');
  }
}

/** DNS-style bucket names. Dot segments are rejected because the URL parser would leave the bucket. */
export function assertBucket(bucket: string): void {
  if (!BUCKET.test(bucket) || bucket.includes('..') || /^\d+\.\d+\.\d+\.\d+$/.test(bucket)) {
    throw new S3dfsApiError(400, 'InvalidBucketName', 'Bucket name must be a DNS-style S3 name');
  }
}

/**
 * Rejects `.` and `..` segments. The WHATWG URL parser collapses both `..` and `%2E%2E`
 * before the request is sent, which would retarget `/_s3dfs/`.
 */
export function assertKey(key: string): void {
  if (!key || key.length > 1024 || key.startsWith('/') || /[\0\r\n\\]/.test(key)) {
    throw new S3dfsApiError(400, 'InvalidArgument', 'Object key is empty or not allowed through MCP');
  }
  const parts = key.split('/');
  const segments = parts[parts.length - 1] === '' ? parts.slice(0, -1) : parts;
  if (segments.length === 0 || segments.some((segment) => segment === '' || segment === '.' || segment === '..')) {
    throw new S3dfsApiError(400, 'InvalidArgument', 'Object key cannot contain empty, ".", or ".." segments');
  }
}

export function bucketPath(bucket: string): string {
  assertBucket(bucket);
  return `/${encodeRfc3986(bucket)}`;
}

export function objectPath(bucket: string, key: string): string {
  assertBucket(bucket);
  assertKey(key);
  const trailing = key.endsWith('/');
  const segments = key.split('/').filter((segment) => segment.length > 0).map(encodeRfc3986);
  return `/${encodeRfc3986(bucket)}/${segments.join('/')}${trailing ? '/' : ''}`;
}

export function copySourceHeader(bucket: string, key: string): string {
  assertBucket(bucket);
  assertKey(key);
  const trailing = key.endsWith('/');
  const segments = key.split('/').filter((segment) => segment.length > 0).map(encodeRfc3986);
  return `${bucket}/${segments.join('/')}${trailing ? '/' : ''}`;
}
