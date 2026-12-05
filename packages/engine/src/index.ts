import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const require = createRequire(import.meta.url);
const rootDir = path.dirname(fileURLToPath(import.meta.url));

function loadAddon(): { Store: new (dataDir: string, options?: NativeOptions) => NativeStore } {
  const candidates = [
    path.join(rootDir, '..', 'build', 'Release', 's3dfs_engine.node'),
    path.join(rootDir, '..', 'build', 'Debug', 's3dfs_engine.node'),
  ];
  let last: unknown;
  for (const file of candidates) {
    try {
      return require(file) as { Store: new (dataDir: string, options?: NativeOptions) => NativeStore };
    } catch (err) {
      last = err;
    }
  }
  throw last instanceof Error ? last : new Error('s3dfs native addon not built; run pnpm --filter @s3dfs/engine build');
}

export interface NativeOptions {
  blockSize?: number;
  bufferSize?: number;
  fsyncOnFlush?: boolean;
  writeThreads?: number;
  writeBlocks?: number;
  /** 设备文件路径。不传时块仍写在 dataDir/blocks 的 .blk 里。 */
  device?: string;
  /** 设备路径是空文件时，先把它扩到这个字节数再格式化。 */
  deviceBytes?: number;
  /** 为 true 时重写已有盘头。已有数据的设备不要打开这个开关。 */
  deviceFormat?: boolean;
}

export type CompressType = 'none' | 'zstd' | 'gzip';

export interface PutMeta {
  compressType?: CompressType;
  origSize?: number;
  origCrc?: number;
}

export interface ExtentLocator {
  chained: boolean;
  tombstone?: boolean;
  crc: number;
  mtimeMs: number;
  size: number;
  generation: number;
  extentCount: number;
  recId: number;
  compressType?: CompressType;
  origSize?: number;
  origCrc?: number;
}

export interface ScanEntry {
  key: string;
  locator: ExtentLocator;
}

export interface ObjectMeta {
  size: number;
  crc: number;
  mtimeMs: number;
}

export interface ObjectValue extends ObjectMeta {
  value: Buffer;
}

export interface StoreStats {
  objects: number;
  deleted: number;
  bytesLogical: number;
  bytesOnDisk: number;
  blockFiles: number;
  puts: number;
  gets: number;
  deletes: number;
  flushes: number;
  fsyncs: number;
  indexSlots: number;
  deadBytes: number;
  tickets: number;
  unflushedBytes: number;
  laneWaitUs?: number;
  laneWaitMaxUs?: number;
  laneWaits?: number;
  laneDepthMax?: number;
  bodyUs?: number;
  bodyMaxUs?: number;
  bodyWrites?: number;
  slotUs?: number;
  slotMaxUs?: number;
  slotWrites?: number;
}

interface NativeStore {
  put(key: string, value: Buffer, meta?: PutMeta): ExtentLocator;
  putAsync(key: string, value: Buffer | Buffer[], meta?: PutMeta): Promise<ExtentLocator>;
  putBatch(items: { key: string; value: Buffer }[]): ExtentLocator[];
  get(key: string, locator: ExtentLocator): ObjectValue | null;
  getSpan(key: string, locator: ExtentLocator, start: number, len: number): Buffer;
  putChunks(key: string, chunks: Buffer[]): ExtentLocator;
  writeBegin(key: string): number;
  write(id: number, chunk: Buffer): void;
  writeFinish(id: number, meta?: PutMeta): ExtentLocator;
  writeAbort(id: number): void;
  head(key: string, locator: ExtentLocator): ObjectMeta | null;
  tombstone(key: string, recId?: number): boolean | void;
  scan(): ScanEntry[];
  scanAsync(): Promise<ScanEntry[]>;
  audit(): { records: number; bad: number; bytes: number };
  flush(): void;
  sync(): void;
  compact(): StoreStats;
  stats(): StoreStats;
  serve(host: string, port: number, onRequest: (req: { method: string; url: string; headers: Record<string, string>; body: Buffer }) => { status: number; body?: string | Buffer; headers?: Record<string, string> } | Promise<{ status: number; body?: string | Buffer; headers?: Record<string, string> }>): number;
  serveStages(options: { port: number; backend: number; netThreads: number; blkThreads: number; accessKey: string; secret: string }, onIndexed: (job: StageJob) => void): void;
  stageReply(id: number, status?: number): void;
  close(): void;
}

export interface StageJob {
  id: number;
  objectKey: string;
  crc: number;
  size: number;
  body: Buffer;
  locator: ExtentLocator;
}

const addon = loadAddon();

export interface OpenOptions extends NativeOptions {
  dataDir: string;
}

export class Store {
  private inner: NativeStore;

  private constructor(inner: NativeStore) {
    this.inner = inner;
  }

  static open(options: OpenOptions): Store {
    const { dataDir, ...rest } = options;
    return new Store(new addon.Store(dataDir, rest));
  }

  put(key: string, value: Buffer, meta?: PutMeta): ExtentLocator {
    return this.inner.put(key, value, meta);
  }

  putAsync(key: string, value: Buffer | Buffer[], meta?: PutMeta): Promise<ExtentLocator> {
    return this.inner.putAsync(key, value, meta);
  }

  putBatch(items: { key: string; value: Buffer }[]): ExtentLocator[] {
    return this.inner.putBatch(items);
  }

  get(key: string, locator: ExtentLocator): ObjectValue | null {
    return this.inner.get(key, locator);
  }

  getSpan(key: string, locator: ExtentLocator, start: number, len: number): Buffer {
    return this.inner.getSpan(key, locator, start, len);
  }

  putChunks(key: string, chunks: Buffer[]): ExtentLocator {
    return this.inner.putChunks(key, chunks);
  }

  writeBegin(key: string): number {
    return this.inner.writeBegin(key);
  }

  write(id: number, chunk: Buffer): void {
    this.inner.write(id, chunk);
  }

  writeFinish(id: number, meta?: PutMeta): ExtentLocator {
    return this.inner.writeFinish(id, meta);
  }

  writeAbort(id: number): void {
    this.inner.writeAbort(id);
  }

  head(key: string, locator: ExtentLocator): ObjectMeta | null {
    return this.inner.head(key, locator);
  }

  tombstone(key: string, recId?: number): boolean {
    if (!recId) {
      this.inner.tombstone(key);
      return true;
    }
    return this.inner.tombstone(key, recId) !== false;
  }

  scan(): ScanEntry[] {
    return this.inner.scan();
  }

  scanAsync(): Promise<ScanEntry[]> {
    return this.inner.scanAsync();
  }

  audit(): { records: number; bad: number; bytes: number } {
    return this.inner.audit();
  }

  flush(): void {
    this.inner.flush();
  }

  sync(): void {
    this.inner.sync();
  }

  compact(): StoreStats {
    return this.inner.compact();
  }

  stats(): StoreStats {
    return this.inner.stats();
  }

  serve(
    host: string,
    port: number,
    onRequest: (req: { method: string; url: string; headers: Record<string, string>; body: Buffer }) => {
      status: number;
      body?: string | Buffer;
      headers?: Record<string, string>;
    },
  ): number {
    return this.inner.serve(host, port, onRequest);
  }

  serveStages(
    options: { port: number; backend: number; netThreads: number; blkThreads: number; accessKey: string; secret: string },
    onIndexed: (job: StageJob) => void,
  ): void {
    this.inner.serveStages(options, onIndexed);
  }

  stageReply(id: number, status?: number): void {
    this.inner.stageReply(id, status);
  }

  close(): void {
    this.inner.close();
  }
}
