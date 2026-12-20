import type { BlockHealth, BlockStats, CompressType, ExtentLocator, ObjectValue } from './types.js';
import { ControlError, extentFromLocator } from './types.js';
import { peerFetch, peerScheme } from './tls.js';

export interface BlockPutMeta {
  compressType?: CompressType;
  origSize?: number;
  origCrc?: number;
}

function blockUrl(address: string, path: string): string {
  const base = address.startsWith('http://') || address.startsWith('https://') ? address : `${peerScheme()}://${address}`;
  return `${base}${path}`;
}

const BLOCK_TIMEOUT_MS = 2000;

async function fetchTimed(url: string, init: RequestInit | undefined, timeoutMs: number): Promise<Response> {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    return await peerFetch(url, { ...init, signal: ac.signal });
  } catch (err) {
    if (ac.signal.aborted) {
      throw new ControlError('BLOCK_UNAVAILABLE', `block timed out ${url}`);
    }
    throw err;
  } finally {
    clearTimeout(timer);
  }
}

function locatorHeaders(key: string, loc?: ExtentLocator): Record<string, string> {
  const headers: Record<string, string> = {
    'x-s3dfs-key': encodeURIComponent(key),
  };
  if (loc) {
    headers['x-s3dfs-locator'] = encodeURIComponent(JSON.stringify(extentFromLocator(loc)));
  }
  return headers;
}

export async function blockHealth(address: string, timeoutMs = 2000): Promise<BlockHealth | null> {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    const res = await peerFetch(blockUrl(address, '/health'), { signal: ac.signal });
    if (!res.ok) {
      return null;
    }
    return (await res.json()) as BlockHealth;
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

export async function blockWriteBegin(address: string, key: string): Promise<{
  write(chunk: Buffer): Promise<void>;
  finish(meta: BlockPutMeta): Promise<ExtentLocator>;
  abort(): Promise<void>;
}> {
  const opened = await fetchTimed(blockUrl(address, '/_s3dfs/block/write/begin'), {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...locatorHeaders(key) },
  }, BLOCK_TIMEOUT_MS);
  if (!opened.ok) {
    throw new ControlError('BLOCK_UNAVAILABLE', `block write begin ${address} ${opened.status}`);
  }
  const { id } = (await opened.json()) as { id: string };
  const headers = { 'content-type': 'application/octet-stream', 'x-s3dfs-write': id };
  return {
    async write(chunk: Buffer) {
      const res = await fetchTimed(blockUrl(address, '/_s3dfs/block/write/chunk'), { method: 'POST', headers, body: chunk }, BLOCK_TIMEOUT_MS);
      if (!res.ok) {
        throw new ControlError('BLOCK_UNAVAILABLE', `block write chunk ${address} ${res.status}`);
      }
    },
    async finish(meta: BlockPutMeta) {
      const res = await fetchTimed(blockUrl(address, '/_s3dfs/block/write/finish'), {
        method: 'POST',
        headers: { ...headers, 'x-s3dfs-meta': encodeURIComponent(JSON.stringify(meta)) },
      }, BLOCK_TIMEOUT_MS);
      if (!res.ok) {
        throw new ControlError('BLOCK_UNAVAILABLE', `block write finish ${address} ${res.status}`);
      }
      return (await res.json()) as ExtentLocator;
    },
    async abort() {
      await fetchTimed(blockUrl(address, '/_s3dfs/block/write/abort'), { method: 'POST', headers }, BLOCK_TIMEOUT_MS).catch(() => undefined);
    },
  };
}

export async function blockPut(
  address: string,
  key: string,
  value: Buffer,
  meta?: BlockPutMeta,
): Promise<ExtentLocator> {
  const headers: Record<string, string> = {
    'content-type': 'application/octet-stream',
    ...locatorHeaders(key),
  };
  if (meta) {
    headers['x-s3dfs-meta'] = encodeURIComponent(JSON.stringify(meta));
  }
  const res = await fetchTimed(blockUrl(address, '/_s3dfs/block/put'), {
    method: 'POST',
    headers,
    body: value,
  }, BLOCK_TIMEOUT_MS);
  if (!res.ok) {
    throw new ControlError('BLOCK_UNAVAILABLE', `block put ${address} ${res.status}: ${await res.text()}`);
  }
  return (await res.json()) as ExtentLocator;
}

export async function blockGet(
  address: string,
  key: string,
  loc: ExtentLocator,
  range?: { start: number; end: number },
  timeoutMs = BLOCK_TIMEOUT_MS,
): Promise<ObjectValue | null> {
  const query = range ? `&start=${range.start}&end=${range.end}` : '';
  const res = await fetchTimed(blockUrl(address, `/_s3dfs/block/get?key=${encodeURIComponent(key)}${query}`), {
    headers: locatorHeaders(key, loc),
  }, timeoutMs);
  if (res.status === 404) {
    return null;
  }
  if (!res.ok) {
    throw new ControlError('BLOCK_UNAVAILABLE', `block get ${address} ${res.status}`);
  }
  const value = Buffer.from(await res.arrayBuffer());
  return {
    value,
    size: Number(res.headers.get('x-s3dfs-size') ?? value.length),
    crc: Number(res.headers.get('x-s3dfs-crc') ?? 0),
    mtimeMs: Number(res.headers.get('x-s3dfs-mtime') ?? 0),
  };
}

export async function blockHead(address: string, key: string, loc: ExtentLocator): Promise<Omit<ObjectValue, 'value'> | null> {
  const res = await fetchTimed(blockUrl(address, `/_s3dfs/block/head?key=${encodeURIComponent(key)}`), {
    method: 'GET',
    headers: locatorHeaders(key, loc),
  }, BLOCK_TIMEOUT_MS);
  if (res.status === 404) {
    return null;
  }
  if (!res.ok) {
    throw new ControlError('BLOCK_UNAVAILABLE', `block head ${address} ${res.status}`);
  }
  return (await res.json()) as { size: number; crc: number; mtimeMs: number };
}

export async function blockFlush(address: string): Promise<void> {
  const res = await fetchTimed(blockUrl(address, '/_s3dfs/block/flush'), { method: 'POST' }, BLOCK_TIMEOUT_MS);
  if (!res.ok) {
    throw new ControlError('BLOCK_UNAVAILABLE', `block flush ${address} ${res.status}`);
  }
}

export async function blockCompact(address: string): Promise<BlockStats> {
  const res = await fetchTimed(blockUrl(address, '/_s3dfs/block/compact'), { method: 'POST' }, BLOCK_TIMEOUT_MS);
  if (!res.ok) {
    throw new ControlError('BLOCK_UNAVAILABLE', `block compact ${address} ${res.status}: ${await res.text()}`);
  }
  return (await res.json()) as BlockStats;
}

export async function blockStats(address: string): Promise<BlockStats> {
  const res = await fetchTimed(blockUrl(address, '/_s3dfs/block/stats'), undefined, BLOCK_TIMEOUT_MS);
  if (!res.ok) {
    throw new ControlError('BLOCK_UNAVAILABLE', `block stats ${address} ${res.status}`);
  }
  return (await res.json()) as BlockStats;
}

/** True when this recId was tombstoned or was already gone. False when a newer record is current. */
export async function blockTombstone(address: string, key: string, recId?: number): Promise<boolean> {
  const res = await fetchTimed(blockUrl(address, '/_s3dfs/block/delete'), {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...locatorHeaders(key) },
    body: JSON.stringify(recId ? { key, recId } : { key }),
  }, BLOCK_TIMEOUT_MS);
  if (res.status === 409) {
    return false;
  }
  if (!res.ok && res.status !== 404) {
    throw new ControlError('BLOCK_UNAVAILABLE', `block tombstone ${address} ${res.status}`);
  }
  return true;
}

export async function blockScan(address: string, timeoutMs = 10 * 60 * 1000): Promise<{ key: string; locator: ExtentLocator }[]> {
  const res = await fetchTimed(blockUrl(address, '/_s3dfs/block/scan'), undefined, timeoutMs);
  if (!res.ok) {
    throw new ControlError('BLOCK_UNAVAILABLE', `block scan ${address} ${res.status}`);
  }
  return (await res.json()) as { key: string; locator: ExtentLocator }[];
}
