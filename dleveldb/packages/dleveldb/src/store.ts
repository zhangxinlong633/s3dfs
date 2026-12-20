import { AsyncLocalStorage } from 'node:async_hooks';
import fs from 'node:fs';
import path from 'node:path';
import { crc32 } from 'node:zlib';
import { ClassicLevel } from 'classic-level';

type DirectDb = ClassicLevel<string, Buffer> & {
  putSync(key: string, value: Buffer, options?: { sync?: boolean }): void;
  batchSync(operations: { type: 'put'; key: string; value: Buffer }[], options?: { sync?: boolean }): void;
};

type JoinedPut = {
  key: string;
  value: Buffer;
  mtimeMs: number;
  span: PutSpan | undefined;
  resolve: () => void;
  reject: (err: unknown) => void;
};
import type { KVEntry, KVMeta, KVValue, ScanOptions, ScanResult } from './types.js';

const MAGIC = Buffer.from('DLKV');
const TOMBSTONE = Buffer.from('DLKT');
const HEADER_SIZE = 4 + 4 + 8 + 4;

type Stored = KVValue & { tombstone: boolean };

/** 至少比已有 mtime 大 1。同一毫秒里先删再写时，新值才能盖过墓碑。 */
export function nextMtime(existingMs: number | undefined, now = Date.now()): number {
  if (existingMs === undefined || !Number.isFinite(existingMs)) {
    return now;
  }
  return Math.max(now, existingMs + 1);
}

/** `incoming` lets a primary write win a same-millisecond tie. `tombstone` lets a delete win that tie. */
function shouldReplace(
  existing: Stored | null,
  next: { mtimeMs: number; value: Buffer; tombstone: boolean },
  ties: 'incoming' | 'tombstone',
): boolean {
  if (!existing) {
    return true;
  }
  if (next.mtimeMs !== existing.mtimeMs) {
    return next.mtimeMs > existing.mtimeMs;
  }
  if (next.tombstone !== existing.tombstone) {
    return ties === 'tombstone' ? next.tombstone : !next.tombstone;
  }
  if (next.tombstone) {
    return false;
  }
  return Buffer.compare(existing.value, next.value) < 0;
}

export interface LevelStoreStats {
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
}

/** 包住一次 put 时，记下这次调用里读取和写入各自的墙钟时间。 */
export interface PutSpan {
  getUs: number;
  writeUs: number;
  local: number;
  proxy: number;
}

export const putSpan = new AsyncLocalStorage<PutSpan>();

function sinceUs(start: bigint): number {
  return Number(process.hrtime.bigint() - start) / 1000;
}

export function isLevelDbDir(dir: string): boolean {
  return fs.existsSync(path.join(dir, 'CURRENT')) || fs.existsSync(path.join(dir, 'LOCK'));
}

function isNotFound(err: unknown): boolean {
  if (!err || typeof err !== 'object') {
    return false;
  }
  const code = (err as { code?: string }).code;
  return code === 'LEVEL_NOT_FOUND' || code === 'NOT_FOUND';
}

function encodeRecord(value: Buffer, mtimeMs = Date.now(), tombstone = false): Buffer {
  const rec = Buffer.alloc(HEADER_SIZE + value.length);
  (tombstone ? TOMBSTONE : MAGIC).copy(rec, 0);
  rec.writeUInt32LE(crc32(value) >>> 0, 4);
  rec.writeBigUInt64LE(BigInt(mtimeMs), 8);
  rec.writeUInt32LE(value.length, 16);
  value.copy(rec, HEADER_SIZE);
  return rec;
}

function decodeRecord(raw: Buffer): Stored {
  const magic = raw.length >= 4 ? raw.subarray(0, 4) : Buffer.alloc(0);
  if (raw.length >= HEADER_SIZE && (magic.equals(MAGIC) || magic.equals(TOMBSTONE))) {
    const crc = raw.readUInt32LE(4);
    const mtimeMs = Number(raw.readBigUInt64LE(8));
    const size = raw.readUInt32LE(16);
    const end = Math.min(raw.length, HEADER_SIZE + size);
    const value = raw.subarray(HEADER_SIZE, end);
    return { value, size: value.length, crc, mtimeMs, tombstone: magic.equals(TOMBSTONE) };
  }
  return { value: raw, size: raw.length, crc: crc32(raw) >>> 0, mtimeMs: 0, tombstone: false };
}

function dirSize(dir: string): number {
  let total = 0;
  if (!fs.existsSync(dir)) {
    return 0;
  }
  const stack = [dir];
  while (stack.length > 0) {
    const current = stack.pop()!;
    let entries: fs.Dirent[];
    try {
      entries = fs.readdirSync(current, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const entry of entries) {
      const full = path.join(current, entry.name);
      if (entry.isDirectory()) {
        stack.push(full);
      } else if (entry.isFile()) {
        try {
          total += fs.statSync(full).size;
        } catch {
          // ignore
        }
      }
    }
  }
  return total;
}

export class LevelStore {
  private puts = 0;
  private gets = 0;
  private deletes = 0;
  private flushes = 0;
  private fsyncs = 0;
  private objects = 0;
  private deleted = 0;
  private bytesLogical = 0;
  /** WAL 里有还没同步的写入。空闲的库不刷。 */
  private dirty = false;
  /** 已经排在这条线程上、还没写进 LevelDB 的 put。 */
  private joined: JoinedPut[] = [];
  private joinedTimer: NodeJS.Immediate | null = null;

  private constructor(
    readonly dataDir: string,
    private readonly db: DirectDb,
    private readonly sync: boolean,
  ) {}

  static async open(dataDir: string, opts: { sync?: boolean } = {}): Promise<LevelStore> {
    fs.mkdirSync(dataDir, { recursive: true });
    const db = new ClassicLevel<string, Buffer>(dataDir, {
      keyEncoding: 'utf8',
      valueEncoding: 'buffer',
    });
    await db.open();
    return new LevelStore(dataDir, db as DirectDb, opts.sync ?? false);
  }

  async put(key: string, value: Buffer, mtimeMs = Date.now()): Promise<void> {
    this.commit(key, value, mtimeMs, false, 'incoming');
  }

  /** 主副本上的写入。比已有记录更旧时留下原来的值，包括更新的删除墓碑。 */
  putUnchecked(key: string, value: Buffer, mtimeMs: number): void {
    this.commit(key, value, mtimeMs, false, 'incoming');
  }

  /**
   * 和已经排在这条线程上的 put 合成一次写入。
   * 不额外等待后来的请求。
   */
  joinPut(key: string, value: Buffer, mtimeMs: number): Promise<void> {
    const span = putSpan.getStore();
    return new Promise((resolve, reject) => {
      this.joined.push({ key, value, mtimeMs, span, resolve, reject });
      if (!this.joinedTimer) {
        // 先回到事件循环，让这一轮里已经完成的请求进入队列，再写一次。
        this.joinedTimer = setImmediate(() => {
          this.joinedTimer = setImmediate(() => {
            this.joinedTimer = null;
            this.flushJoined();
          });
        });
      }
    });
  }

  /** 已有更新的值，或相同时间上的删除墓碑时，不覆盖。 */
  putIfNewer(key: string, value: Buffer, mtimeMs: number): void {
    this.commit(key, value, mtimeMs, false, 'tombstone');
  }

  /**
   * 记住一次删除。比墓碑更新的值留着。返回这次是否盖掉了一个还能读到的值。
   * 键原来不存在时也写下墓碑，这样修复不会把落后副本上的旧值抄回来。
   */
  bury(key: string, mtimeMs: number): boolean {
    const existing = this.peek(key);
    const live = Boolean(existing && !existing.tombstone);
    const wrote = this.commit(key, Buffer.alloc(0), mtimeMs, true, 'tombstone');
    return live && wrote;
  }

  /** 含墓碑的当前记录。普通 get 不返回墓碑。 */
  state(key: string): Stored | null {
    return this.peek(key);
  }

  async get(key: string): Promise<KVValue | null> {
    const found = this.peek(key);
    if (!found || found.tombstone) {
      return null;
    }
    this.gets += 1;
    return found;
  }

  async head(key: string): Promise<KVMeta | null> {
    const found = await this.get(key);
    if (!found) {
      return null;
    }
    return { size: found.size, crc: found.crc, mtimeMs: found.mtimeMs };
  }

  async delete(key: string): Promise<boolean> {
    return this.bury(key, Date.now());
  }

  async list(opts: ScanOptions = {}): Promise<ScanResult> {
    const prefix = opts.prefix ?? '';
    const startAfter = opts.startAfter;
    const maxKeys = Math.max(1, opts.maxKeys ?? 1000);
    const objects: KVEntry[] = [];
    let truncated = false;
    const iterator = this.db.iterator({
      gte: startAfter && startAfter >= prefix ? startAfter : prefix,
      keys: true,
      values: true,
    });
    try {
      for await (const [key, raw] of iterator) {
        if (prefix && !key.startsWith(prefix)) {
          break;
        }
        if (startAfter && key <= startAfter) {
          continue;
        }
        if (objects.length >= maxKeys) {
          truncated = true;
          break;
        }
        if (raw === undefined) {
          continue;
        }
        const rec = decodeRecord(raw);
        if (rec.tombstone && !opts.tombstones) {
          continue;
        }
        objects.push({ key, size: rec.tombstone ? 0 : rec.size, crc: rec.crc, mtimeMs: rec.mtimeMs });
      }
    } finally {
      await iterator.close();
    }
    return { objects, truncated };
  }

  async flush(): Promise<void> {
    if (this.sync || !this.dirty) {
      return;
    }
    this.dirty = false;
    this.flushes += 1;
    // LevelDB 没有单独的刷盘接口。写一条同步记录再删掉，把已有的 WAL 落盘。
    const tick = `__dleveldb_flush__:${Date.now()}:${Math.random()}`;
    try {
      this.db.putSync(tick, Buffer.alloc(0), { sync: true });
      await this.db.del(tick, { sync: true });
    } catch (err) {
      this.dirty = true;
      throw err;
    }
    this.fsyncs += 1;
  }

  async compact(): Promise<void> {
    let first: string | undefined;
    let last: string | undefined;
    for await (const key of this.db.keys()) {
      if (first === undefined) {
        first = key;
      }
      last = key;
    }
    if (first !== undefined && last !== undefined) {
      await this.db.compactRange(first, last);
    }
  }

  async close(): Promise<void> {
    if (this.db.status !== 'closed') {
      await this.db.close();
    }
  }

  stats(): LevelStoreStats {
    return {
      objects: this.objects,
      deleted: this.deleted,
      bytesLogical: this.bytesLogical,
      bytesOnDisk: dirSize(this.dataDir),
      blockFiles: 0,
      puts: this.puts,
      gets: this.gets,
      deletes: this.deletes,
      flushes: this.flushes,
      fsyncs: this.fsyncs,
      indexSlots: this.objects,
    };
  }

  private flushJoined(): void {
    const jobs = this.joined.splice(0);
    const pending = new Set(jobs);
    try {
      const staged = new Map<string, { value: Buffer; mtimeMs: number }>();
      const ops: { type: 'put'; key: string; value: Buffer }[] = [];
      const accepted: JoinedPut[] = [];
      for (const job of jobs) {
        const getStarted = process.hrtime.bigint();
        const stagedHit = staged.get(job.key);
        const existing: Stored | null = stagedHit
          ? { value: stagedHit.value, size: stagedHit.value.length, crc: 0, mtimeMs: stagedHit.mtimeMs, tombstone: false }
          : this.peek(job.key);
        if (job.span) {
          job.span.getUs += sinceUs(getStarted);
        }
        if (!shouldReplace(existing, { mtimeMs: job.mtimeMs, value: job.value, tombstone: false }, 'incoming')) {
          pending.delete(job);
          job.resolve();
          continue;
        }
        staged.set(job.key, { value: job.value, mtimeMs: job.mtimeMs });
        ops.push({ type: 'put', key: job.key, value: encodeRecord(job.value, job.mtimeMs) });
        accepted.push(job);
        this.puts += 1;
        if (this.sync) {
          this.fsyncs += 1;
        } else {
          this.dirty = true;
        }
        const wasLive = Boolean(existing && !existing.tombstone);
        if (!wasLive) {
          this.objects += 1;
          this.bytesLogical += job.value.length;
        } else {
          this.bytesLogical += job.value.length - existing!.size;
        }
      }
      const writeStarted = process.hrtime.bigint();
      if (ops.length > 0) {
        this.db.batchSync(ops, { sync: this.sync });
      }
      const each = accepted.length === 0 ? 0 : sinceUs(writeStarted) / accepted.length;
      for (const job of accepted) {
        if (job.span) {
          job.span.writeUs += each;
        }
        pending.delete(job);
        job.resolve();
      }
    } catch (err) {
      for (const job of pending) {
        job.reject(err);
      }
    }
  }

  private commit(
    key: string,
    value: Buffer,
    mtimeMs: number,
    tombstone: boolean,
    ties: 'incoming' | 'tombstone',
  ): boolean {
    const span = putSpan.getStore();
    const getStarted = process.hrtime.bigint();
    const existing = this.peek(key);
    if (span) {
      span.getUs += sinceUs(getStarted);
    }
    if (!shouldReplace(existing, { mtimeMs, value, tombstone }, ties)) {
      return false;
    }
    const writeStarted = process.hrtime.bigint();
    this.db.putSync(key, encodeRecord(value, mtimeMs, tombstone), { sync: this.sync });
    if (span) {
      span.writeUs += sinceUs(writeStarted);
    }
    const wasLive = Boolean(existing && !existing.tombstone);
    if (tombstone) {
      this.deletes += 1;
      if (wasLive) {
        this.deleted += 1;
        this.objects = Math.max(0, this.objects - 1);
        this.bytesLogical = Math.max(0, this.bytesLogical - existing!.size);
      }
    } else {
      this.puts += 1;
      if (wasLive) {
        this.bytesLogical += value.length - existing!.size;
      } else {
        this.objects += 1;
        this.bytesLogical += value.length;
      }
    }
    if (this.sync) {
      this.fsyncs += 1;
    } else {
      this.dirty = true;
    }
    return true;
  }

  private peek(key: string): Stored | null {
    try {
      const raw = this.db.getSync(key);
      if (raw === undefined) {
        return null;
      }
      return decodeRecord(raw);
    } catch (err) {
      if (isNotFound(err)) {
        return null;
      }
      throw err;
    }
  }
}
