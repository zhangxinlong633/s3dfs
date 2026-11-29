import type { S3dfsConfig } from './config.ts';
import { S3dfsApiError } from './errors.ts';
import { bucketPath, copySourceHeader, objectPath } from './paths.ts';
import { canonicalQuery, signHeaders } from './sign.ts';
import {
  deleteObjectsXml,
  parseCopyResult,
  parseDeleteResult,
  parseErrorXml,
  parseListBuckets,
  parseListObjects,
  type DeleteResult,
  type ListObjectsPage,
  type ListedBucket,
} from './xml.ts';

export interface ObjectHead {
  httpStatus: number;
  etag: string | null;
  etagAlgorithm: string | null;
  size: number;
  contentType: string | null;
  lastModified: string | null;
  versionId: string | null;
  metadata: Record<string, string>;
}

export interface ObjectBody extends ObjectHead {
  encoding: 'utf8' | 'base64';
  text?: string;
  base64?: string;
}

interface HttpResult {
  status: number;
  headers: Headers;
  body: Buffer;
}

function metaHeaders(metadata: Record<string, string> | undefined): Record<string, string> {
  const headers: Record<string, string> = {};
  if (!metadata) {
    return headers;
  }
  for (const [name, value] of Object.entries(metadata)) {
    if (!/^[A-Za-z0-9][A-Za-z0-9-]*$/.test(name) || /[\r\n]/.test(value)) {
      throw new S3dfsApiError(400, 'InvalidArgument', `metadata ${name} is not allowed`);
    }
    headers[`x-amz-meta-${name.toLowerCase()}`] = value;
  }
  return headers;
}

function userMetadata(headers: Headers): Record<string, string> {
  const metadata: Record<string, string> = {};
  headers.forEach((value, key) => {
    if (key.startsWith('x-amz-meta-')) {
      metadata[key.slice('x-amz-meta-'.length)] = value;
    }
  });
  return metadata;
}

function objectHead(status: number, headers: Headers): ObjectHead {
  return {
    httpStatus: status,
    etag: headers.get('etag'),
    etagAlgorithm: headers.get('x-s3dfs-etag-algorithm'),
    size: Number(headers.get('content-length') ?? '0'),
    contentType: headers.get('content-type'),
    lastModified: headers.get('last-modified'),
    versionId: headers.get('x-amz-version-id'),
    metadata: userMetadata(headers),
  };
}

function asUtf8(body: Buffer): string | undefined {
  if (body.includes(0)) {
    return undefined;
  }
  const text = body.toString('utf8');
  return Buffer.from(text, 'utf8').equals(body) ? text : undefined;
}

function decodeBase64(value: string): Buffer {
  const trimmed = value.trim();
  if (trimmed.length % 4 !== 0 || !/^[A-Za-z0-9+/]*={0,2}$/.test(trimmed)) {
    throw new S3dfsApiError(400, 'InvalidArgument', 'base64 is not valid');
  }
  return Buffer.from(trimmed, 'base64');
}

export class S3dfsClient {
  constructor(
    private readonly config: S3dfsConfig,
    private readonly fetchImpl: typeof fetch = fetch,
  ) {}

  async listBuckets(): Promise<ListedBucket[]> {
    const res = await this.s3('GET', '/', new URLSearchParams(), Buffer.alloc(0));
    return parseListBuckets(res.body.toString('utf8'));
  }

  async createBucket(bucket: string): Promise<{ bucket: string; httpStatus: number }> {
    const res = await this.s3('PUT', bucketPath(bucket), new URLSearchParams(), Buffer.alloc(0));
    return { bucket, httpStatus: res.status };
  }

  async deleteBucket(bucket: string): Promise<{ bucket: string; httpStatus: number }> {
    const res = await this.s3('DELETE', bucketPath(bucket), new URLSearchParams(), Buffer.alloc(0));
    return { bucket, httpStatus: res.status };
  }

  async listObjects(input: {
    bucket: string;
    prefix?: string;
    delimiter?: string;
    maxKeys?: number;
    startAfter?: string;
  }): Promise<ListObjectsPage> {
    const maxKeys = input.maxKeys ?? 100;
    if (!Number.isInteger(maxKeys) || maxKeys < 1 || maxKeys > 1000) {
      throw new S3dfsApiError(400, 'InvalidArgument', 'maxKeys must be an integer from 1 to 1000');
    }
    const query = new URLSearchParams();
    if (input.prefix) {
      query.set('prefix', input.prefix);
    }
    if (input.delimiter) {
      query.set('delimiter', input.delimiter);
    }
    query.set('max-keys', String(maxKeys));
    if (input.startAfter) {
      query.set('start-after', input.startAfter);
    }
    const res = await this.s3('GET', bucketPath(input.bucket), query, Buffer.alloc(0));
    return parseListObjects(res.body.toString('utf8'));
  }

  async putObject(input: {
    bucket: string;
    key: string;
    text?: string;
    base64?: string;
    metadata?: Record<string, string>;
    ifMatch?: string;
    ifNoneMatch?: string;
  }): Promise<ObjectHead> {
    if (Boolean(input.text !== undefined) === Boolean(input.base64 !== undefined)) {
      throw new S3dfsApiError(400, 'InvalidArgument', 'put_object needs exactly one of text or base64');
    }
    const body = input.text !== undefined ? Buffer.from(input.text, 'utf8') : decodeBase64(input.base64 ?? '');
    this.assertSize(body.length);
    const headers: Record<string, string> = {
      'content-type': 'application/octet-stream',
      ...metaHeaders(input.metadata),
    };
    if (input.ifMatch) {
      headers['if-match'] = input.ifMatch;
    }
    if (input.ifNoneMatch) {
      headers['if-none-match'] = input.ifNoneMatch;
    }
    const res = await this.s3('PUT', objectPath(input.bucket, input.key), new URLSearchParams(), body, headers);
    return objectHead(res.status, res.headers);
  }

  async headObject(bucket: string, key: string): Promise<ObjectHead> {
    const res = await this.s3('HEAD', objectPath(bucket, key), new URLSearchParams(), Buffer.alloc(0));
    return objectHead(res.status, res.headers);
  }

  async getObject(bucket: string, key: string): Promise<ObjectBody> {
    const head = await this.headObject(bucket, key);
    if (head.size > this.config.maxObjectBytes) {
      throw new S3dfsApiError(
        400,
        'EntityTooLarge',
        `Object is ${head.size} bytes. MCP returns at most ${this.config.maxObjectBytes} bytes; use the S3 API for the rest`,
      );
    }
    const res = await this.s3('GET', objectPath(bucket, key), new URLSearchParams(), Buffer.alloc(0));
    if (res.body.length > this.config.maxObjectBytes) {
      throw new S3dfsApiError(
        400,
        'EntityTooLarge',
        `Object is ${res.body.length} bytes. MCP returns at most ${this.config.maxObjectBytes} bytes; use the S3 API for the rest`,
      );
    }
    const text = asUtf8(res.body);
    const view = objectHead(res.status, res.headers);
    return text !== undefined
      ? { ...view, size: res.body.length, encoding: 'utf8', text }
      : { ...view, size: res.body.length, encoding: 'base64', base64: res.body.toString('base64') };
  }

  async deleteObject(bucket: string, key: string): Promise<{ bucket: string; key: string; httpStatus: number }> {
    const res = await this.s3('DELETE', objectPath(bucket, key), new URLSearchParams(), Buffer.alloc(0));
    return { bucket, key, httpStatus: res.status };
  }

  async deleteObjects(bucket: string, keys: string[], quiet = false): Promise<DeleteResult & { httpStatus: number }> {
    if (keys.length < 1 || keys.length > 1000) {
      throw new S3dfsApiError(400, 'InvalidArgument', 'delete_objects takes 1 to 1000 keys');
    }
    for (const key of keys) {
      objectPath(bucket, key);
    }
    const query = new URLSearchParams();
    query.set('delete', '');
    const body = Buffer.from(deleteObjectsXml(keys, quiet), 'utf8');
    const res = await this.s3('POST', bucketPath(bucket), query, body, { 'content-type': 'application/xml' });
    return { httpStatus: res.status, ...parseDeleteResult(res.body.toString('utf8')) };
  }

  async copyObject(input: {
    sourceBucket: string;
    sourceKey: string;
    bucket: string;
    key: string;
  }): Promise<{ httpStatus: number; etag: string; lastModified: string }> {
    const res = await this.s3('PUT', objectPath(input.bucket, input.key), new URLSearchParams(), Buffer.alloc(0), {
      'x-amz-copy-source': copySourceHeader(input.sourceBucket, input.sourceKey),
    });
    return { httpStatus: res.status, ...parseCopyResult(res.body.toString('utf8')) };
  }

  health(): Promise<Record<string, unknown>> {
    return this.admin('GET', '/_s3dfs/health', true);
  }

  stats(): Promise<Record<string, unknown>> {
    return this.admin('GET', '/_s3dfs/stats');
  }

  cluster(): Promise<Record<string, unknown>> {
    return this.admin('GET', '/_s3dfs/cluster');
  }

  metrics(): Promise<Record<string, unknown>> {
    return this.admin('GET', '/_s3dfs/metrics');
  }

  modules(): Promise<Record<string, unknown>> {
    return this.admin('GET', '/_s3dfs/modules');
  }

  decisions(): Promise<Record<string, unknown>> {
    return this.admin('GET', '/_s3dfs/decisions');
  }

  flush(): Promise<Record<string, unknown>> {
    return this.admin('POST', '/_s3dfs/flush');
  }

  compact(): Promise<Record<string, unknown>> {
    return this.admin('POST', '/_s3dfs/compact');
  }

  repair(): Promise<Record<string, unknown>> {
    return this.admin('POST', '/_s3dfs/repair');
  }

  patrol(): Promise<Record<string, unknown>> {
    return this.admin('POST', '/_s3dfs/patrol');
  }

  private assertSize(size: number): void {
    if (size > this.config.maxObjectBytes) {
      throw new S3dfsApiError(
        400,
        'EntityTooLarge',
        `Object is ${size} bytes. MCP accepts at most ${this.config.maxObjectBytes} bytes; use the S3 API for the rest`,
      );
    }
  }

  private async s3(
    method: string,
    path: string,
    query: URLSearchParams,
    body: Buffer,
    headers: Record<string, string> = {},
  ): Promise<HttpResult> {
    const res = await this.request(method, path, query, body, headers);
    if (res.status < 200 || res.status >= 300) {
      throw this.errorFrom(method, path, res);
    }
    return res;
  }

  private async admin(method: string, path: string, allowUnavailable = false): Promise<Record<string, unknown>> {
    const res = await this.request(method, path, new URLSearchParams(), Buffer.alloc(0), {});
    const ok = res.status >= 200 && res.status < 300;
    if (!ok && !(allowUnavailable && res.status === 503)) {
      throw this.errorFrom(method, path, res);
    }
    const text = res.body.toString('utf8');
    const parsed: unknown = text ? JSON.parse(text) : {};
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      return { httpStatus: res.status, ...(parsed as Record<string, unknown>) };
    }
    return { httpStatus: res.status, value: parsed };
  }

  private errorFrom(method: string, path: string, res: HttpResult): S3dfsApiError {
    const text = res.body.toString('utf8');
    const xml = parseErrorXml(text);
    const code = xml?.code ?? (res.status === 401 || res.status === 403 ? 'AccessDenied' : 'HttpError');
    const detail = xml?.message ?? (text.trim() || `HTTP ${res.status}`);
    const requestId = res.headers.get('x-amz-request-id');
    const suffix = requestId ? ` requestId=${requestId}` : '';
    return new S3dfsApiError(res.status, code, `${method} ${path} failed (${res.status} ${code}): ${detail}${suffix}`);
  }

  private async request(
    method: string,
    path: string,
    query: URLSearchParams,
    body: Buffer,
    extra: Record<string, string>,
  ): Promise<HttpResult> {
    const headers: Record<string, string> = { ...extra };
    if (this.config.patrolToken && path.startsWith('/_s3dfs/')) {
      headers['x-s3dfs-patrol-token'] = this.config.patrolToken;
    }
    const signed = this.config.accessKeyId && this.config.secretAccessKey
      ? signHeaders({
          method,
          path,
          query,
          headers: { ...headers, host: new URL(this.config.apiUrl).host },
          body,
          accessKeyId: this.config.accessKeyId,
          secretAccessKey: this.config.secretAccessKey,
          region: this.config.region,
          now: this.config.now?.(),
        })
      : headers;
    delete signed.host;
    const queryString = canonicalQuery(query);
    const url = `${this.config.apiUrl}${path}${queryString ? `?${queryString}` : ''}`;
    const res = await this.fetchImpl(url, {
      method,
      headers: signed,
      body: body.length > 0 ? new Uint8Array(body) : undefined,
      signal: AbortSignal.timeout(120_000),
    });
    return {
      status: res.status,
      headers: res.headers,
      body: Buffer.from(await res.arrayBuffer()),
    };
  }
}
