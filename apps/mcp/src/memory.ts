import type { S3dfsClient } from './client.ts';
import { S3dfsApiError } from './errors.ts';
import { assertBucket, assertKey, assertNamespace } from './paths.ts';

export interface MemoryRecord {
  namespace: string;
  key: string;
  text: string;
  tags: string[];
  updatedAt: string;
}

/** A search hit. `text` is present when the note is short enough to keep in the catalog. */
export interface MemoryHit {
  namespace: string;
  key: string;
  tags: string[];
  updatedAt: string;
  preview: string;
  text?: string;
}

export interface MemoryPage {
  bucket: string;
  namespace: string;
  memories: MemoryHit[];
  truncated: boolean;
  nextToken?: string;
}

const CATALOG_KEY = '_catalog';
const PREVIEW_CHARS = 240;
const INLINE_CHARS = 512;
const CATALOG_CAP = 1000;
const SCAN_CAP = 200;

interface CatalogEntry {
  key: string;
  tags: string[];
  preview: string;
  text?: string;
  updatedAt: string;
}

interface CatalogState {
  etag: string | null;
  entries: CatalogEntry[];
}

function tagsOf(tags: string[] | undefined): string[] {
  if (!tags) {
    return [];
  }
  if (tags.length > 16) {
    throw new S3dfsApiError(400, 'InvalidArgument', 'A memory has at most 16 tags');
  }
  return tags.map((tag) => {
    const value = tag.trim();
    if (!value || value.length > 64 || /[\r\n]/.test(value)) {
      throw new S3dfsApiError(400, 'InvalidArgument', 'A memory tag must be 1 to 64 characters without newlines');
    }
    return value;
  });
}

export function memoryObjectKey(namespace: string, key: string): string {
  assertNamespace(namespace);
  const objectKey = `${namespace}/${key}`;
  assertKey(objectKey);
  return objectKey;
}

function assertUserKey(namespace: string, key: string): string {
  if (!key || key === CATALOG_KEY || key.startsWith('_')) {
    throw new S3dfsApiError(400, 'InvalidArgument', 'Memory keys cannot start with _');
  }
  return memoryObjectKey(namespace, key);
}

function previewOf(text: string): string {
  const flat = text.replace(/\s+/g, ' ').trim();
  return flat.length <= PREVIEW_CHARS ? flat : `${flat.slice(0, PREVIEW_CHARS)}…`;
}

function entryFrom(record: MemoryRecord): CatalogEntry {
  const entry: CatalogEntry = {
    key: record.key,
    tags: record.tags,
    preview: previewOf(record.text),
    updatedAt: record.updatedAt,
  };
  if (record.text.length <= INLINE_CHARS) {
    entry.text = record.text;
  }
  return entry;
}

function hitFrom(namespace: string, entry: CatalogEntry): MemoryHit {
  return {
    namespace,
    key: entry.key,
    tags: entry.tags,
    updatedAt: entry.updatedAt,
    preview: entry.preview,
    ...(entry.text !== undefined ? { text: entry.text } : {}),
  };
}

function matches(entry: CatalogEntry, query: string): boolean {
  if (!query) {
    return true;
  }
  const haystack = `${entry.key}\n${entry.preview}\n${entry.text ?? ''}\n${entry.tags.join('\n')}`.toLowerCase();
  return haystack.includes(query);
}

function parseStored(namespace: string, key: string, text: string, fallbackUpdatedAt: string): MemoryRecord {
  try {
    const parsed = JSON.parse(text) as Partial<MemoryRecord>;
    if (parsed && typeof parsed.text === 'string') {
      const tags = Array.isArray(parsed.tags) ? parsed.tags.filter((tag): tag is string => typeof tag === 'string') : [];
      return {
        namespace,
        key,
        text: parsed.text,
        tags,
        updatedAt: typeof parsed.updatedAt === 'string' ? parsed.updatedAt : fallbackUpdatedAt,
      };
    }
  } catch {
    // A plain object in this prefix is still readable as a note.
  }
  return { namespace, key, text, tags: [], updatedAt: fallbackUpdatedAt };
}

function parseCatalog(text: string): CatalogEntry[] {
  try {
    const parsed = JSON.parse(text) as { entries?: unknown };
    if (!Array.isArray(parsed.entries)) {
      return [];
    }
    return parsed.entries.flatMap((item) => {
      if (!item || typeof item !== 'object') {
        return [];
      }
      const entry = item as Partial<CatalogEntry>;
      if (typeof entry.key !== 'string' || typeof entry.preview !== 'string' || typeof entry.updatedAt !== 'string') {
        return [];
      }
      const tags = Array.isArray(entry.tags) ? entry.tags.filter((tag): tag is string => typeof tag === 'string') : [];
      const next: CatalogEntry = { key: entry.key, tags, preview: entry.preview, updatedAt: entry.updatedAt };
      if (typeof entry.text === 'string') {
        next.text = entry.text;
      }
      return [next];
    });
  } catch {
    return [];
  }
}

/** Durable notes for an agent. Each note is one S3 object. Search reads one catalog object per namespace. */
export class AgentMemory {
  constructor(
    private readonly client: S3dfsClient,
    readonly bucket: string,
    private readonly defaultNamespace: string,
    private readonly now: () => Date = () => new Date(),
  ) {
    assertBucket(bucket);
    assertNamespace(defaultNamespace);
  }

  namespace(value: string | undefined): string {
    const namespace = value && value.length > 0 ? value : this.defaultNamespace;
    assertNamespace(namespace);
    return namespace;
  }

  async write(input: { namespace?: string; key: string; text: string; tags?: string[] }): Promise<MemoryRecord> {
    if (!input.text) {
      throw new S3dfsApiError(400, 'InvalidArgument', 'Memory text is empty');
    }
    const namespace = this.namespace(input.namespace);
    const objectKey = assertUserKey(namespace, input.key);
    const record: MemoryRecord = {
      namespace,
      key: input.key,
      text: input.text,
      tags: tagsOf(input.tags),
      updatedAt: this.now().toISOString(),
    };
    await this.client.createBucket(this.bucket);
    await this.client.putObject({
      bucket: this.bucket,
      key: objectKey,
      text: JSON.stringify(record),
      metadata: { kind: 'memory' },
    });
    await this.updateCatalog(namespace, (entries) => [entryFrom(record), ...entries.filter((entry) => entry.key !== record.key)]);
    return record;
  }

  async read(input: { namespace?: string; key: string }): Promise<{ found: true; memory: MemoryRecord } | { found: false; namespace: string; key: string }> {
    const namespace = this.namespace(input.namespace);
    const objectKey = assertUserKey(namespace, input.key);
    try {
      const got = await this.client.getObject(this.bucket, objectKey);
      if (got.text === undefined) {
        return { found: false, namespace, key: input.key };
      }
      return { found: true, memory: parseStored(namespace, input.key, got.text, got.lastModified ?? this.now().toISOString()) };
    } catch (err) {
      if (err instanceof S3dfsApiError && err.status === 404) {
        return { found: false, namespace, key: input.key };
      }
      throw err;
    }
  }

  async remove(input: { namespace?: string; key: string }): Promise<{ bucket: string; namespace: string; key: string; deleted: boolean }> {
    const namespace = this.namespace(input.namespace);
    const objectKey = assertUserKey(namespace, input.key);
    let deleted = true;
    try {
      await this.client.deleteObject(this.bucket, objectKey);
    } catch (err) {
      if (!(err instanceof S3dfsApiError) || err.status !== 404) {
        throw err;
      }
      deleted = false;
    }
    await this.updateCatalog(namespace, (entries) => entries.filter((entry) => entry.key !== input.key));
    return { bucket: this.bucket, namespace, key: input.key, deleted };
  }

  /**
   * Newest notes first, from the namespace catalog. A query matches key, preview, short text, and tags.
   * Call read() for a note whose full text is not in the hit.
   */
  async search(input: { namespace?: string; query?: string; prefix?: string; limit?: number; startAfter?: string } = {}): Promise<MemoryPage> {
    const namespace = this.namespace(input.namespace);
    const want = input.limit === undefined ? 20 : input.limit;
    if (!Number.isInteger(want) || want < 1 || want > 50) {
      throw new S3dfsApiError(400, 'InvalidArgument', 'Memory search limit must be an integer from 1 to 50');
    }
    if (input.prefix) {
      memoryObjectKey(namespace, input.prefix.endsWith('/') ? `${input.prefix}keep` : input.prefix);
    }
    if (input.startAfter) {
      assertUserKey(namespace, input.startAfter);
    }
    const catalog = await this.catalogForSearch(namespace);
    const query = (input.query ?? '').trim().toLowerCase();
    const matched = catalog.entries.filter((entry) => {
      if (input.prefix && !entry.key.startsWith(input.prefix)) {
        return false;
      }
      return matches(entry, query);
    });
    const start = input.startAfter ? matched.findIndex((entry) => entry.key === input.startAfter) + 1 : 0;
    const page = matched.slice(Math.max(0, start), Math.max(0, start) + want);
    const truncated = start + page.length < matched.length;
    return {
      bucket: this.bucket,
      namespace,
      memories: page.map((entry) => hitFrom(namespace, entry)),
      truncated,
      nextToken: truncated ? page[page.length - 1]?.key : undefined,
    };
  }

  /** Newest notes plus cluster health, for the start of an agent turn. */
  async brief(namespace?: string): Promise<{ namespace: string; memories: MemoryHit[]; health: Record<string, unknown> }> {
    const ns = this.namespace(namespace);
    const [memories, health] = await Promise.all([
      this.search({ namespace: ns, limit: 10 }),
      this.client.health().catch((err: unknown) => ({
        ok: false,
        error: err instanceof Error ? err.message : String(err),
      })),
    ]);
    return { namespace: ns, memories: memories.memories, health };
  }

  private catalogKey(namespace: string): string {
    return memoryObjectKey(namespace, CATALOG_KEY);
  }

  private async loadCatalog(namespace: string): Promise<CatalogState> {
    try {
      const got = await this.client.getObject(this.bucket, this.catalogKey(namespace));
      return { etag: got.etag, entries: got.text ? parseCatalog(got.text) : [] };
    } catch (err) {
      if (err instanceof S3dfsApiError && err.status === 404) {
        return { etag: null, entries: [] };
      }
      throw err;
    }
  }

  private async catalogForSearch(namespace: string): Promise<CatalogState> {
    const current = await this.loadCatalog(namespace);
    if (current.etag || current.entries.length > 0) {
      return current;
    }
    const rebuilt = await this.scanNotes(namespace);
    if (rebuilt.length === 0) {
      return current;
    }
    await this.saveCatalog(namespace, rebuilt, null);
    return this.loadCatalog(namespace);
  }

  private async updateCatalog(namespace: string, change: (entries: CatalogEntry[]) => CatalogEntry[]): Promise<void> {
    for (let attempt = 0; attempt < 4; attempt++) {
      const current = await this.loadCatalog(namespace);
      const entries = change(current.entries).slice(0, CATALOG_CAP);
      try {
        await this.saveCatalog(namespace, entries, current.etag);
        return;
      } catch (err) {
        if (err instanceof S3dfsApiError && err.status === 412 && attempt < 3) {
          continue;
        }
        throw err;
      }
    }
  }

  private async saveCatalog(namespace: string, entries: CatalogEntry[], etag: string | null): Promise<void> {
    await this.client.putObject({
      bucket: this.bucket,
      key: this.catalogKey(namespace),
      text: JSON.stringify({ v: 1, entries }),
      metadata: { kind: 'memory-catalog' },
      ifMatch: etag ?? undefined,
      ifNoneMatch: etag ? undefined : '*',
    });
  }

  private async scanNotes(namespace: string): Promise<CatalogEntry[]> {
    const found: CatalogEntry[] = [];
    let startAfter: string | undefined;
    let scanned = 0;
    while (scanned < SCAN_CAP && found.length < CATALOG_CAP) {
      const page = await this.client.listObjects({
        bucket: this.bucket,
        prefix: `${namespace}/`,
        maxKeys: Math.min(50, SCAN_CAP - scanned),
        startAfter,
      });
      if (page.objects.length === 0) {
        break;
      }
      for (const object of page.objects) {
        scanned += 1;
        const key = object.key.startsWith(`${namespace}/`) ? object.key.slice(namespace.length + 1) : object.key;
        if (key.startsWith('_')) {
          continue;
        }
        try {
          const got = await this.client.getObject(this.bucket, object.key);
          if (got.text !== undefined) {
            found.push(entryFrom(parseStored(namespace, key, got.text, got.lastModified ?? object.lastModified)));
          }
        } catch (err) {
          if (!(err instanceof S3dfsApiError) || err.status !== 404) {
            throw err;
          }
        }
        if (scanned >= SCAN_CAP) {
          break;
        }
      }
      if (!page.truncated) {
        break;
      }
      startAfter = page.objects[page.objects.length - 1]?.key;
      if (!startAfter) {
        break;
      }
    }
    found.sort((a, b) => (a.updatedAt < b.updatedAt ? 1 : a.updatedAt > b.updatedAt ? -1 : 0));
    return found;
  }
}
