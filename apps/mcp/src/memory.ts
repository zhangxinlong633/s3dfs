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

export interface MemoryPage {
  bucket: string;
  namespace: string;
  memories: MemoryRecord[];
  truncated: boolean;
  nextToken?: string;
}

const SCAN_CAP = 200;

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

function matches(record: MemoryRecord, query: string): boolean {
  if (!query) {
    return true;
  }
  const haystack = `${record.key}\n${record.text}\n${record.tags.join('\n')}`.toLowerCase();
  return haystack.includes(query);
}

/** Durable notes for an agent. Each note is one S3 object in the memory bucket. */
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
    const objectKey = memoryObjectKey(namespace, input.key);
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
    return record;
  }

  async read(input: { namespace?: string; key: string }): Promise<{ found: true; memory: MemoryRecord } | { found: false; namespace: string; key: string }> {
    const namespace = this.namespace(input.namespace);
    const objectKey = memoryObjectKey(namespace, input.key);
    try {
      const got = await this.client.getObject(this.bucket, objectKey);
      if (got.text === undefined) {
        return { found: false, namespace, key: input.key };
      }
      return { found: true, memory: parseStored(namespace, input.key, got.text, got.lastModified ?? recordTime(this.now)) };
    } catch (err) {
      if (err instanceof S3dfsApiError && err.status === 404) {
        return { found: false, namespace, key: input.key };
      }
      throw err;
    }
  }

  async remove(input: { namespace?: string; key: string }): Promise<{ bucket: string; namespace: string; key: string; deleted: boolean }> {
    const namespace = this.namespace(input.namespace);
    const objectKey = memoryObjectKey(namespace, input.key);
    try {
      await this.client.deleteObject(this.bucket, objectKey);
      return { bucket: this.bucket, namespace, key: input.key, deleted: true };
    } catch (err) {
      if (err instanceof S3dfsApiError && err.status === 404) {
        return { bucket: this.bucket, namespace, key: input.key, deleted: false };
      }
      throw err;
    }
  }

  /**
   * Lists notes under one namespace. A query keeps notes whose key, text, or tags contain it.
   * The scan stops after 200 objects. `nextToken` is a memory key to pass back as `startAfter`.
   */
  async search(input: { namespace?: string; query?: string; prefix?: string; limit?: number; startAfter?: string } = {}): Promise<MemoryPage> {
    const namespace = this.namespace(input.namespace);
    const want = input.limit === undefined ? 20 : input.limit;
    if (!Number.isInteger(want) || want < 1 || want > 50) {
      throw new S3dfsApiError(400, 'InvalidArgument', 'Memory search limit must be an integer from 1 to 50');
    }
    const query = (input.query ?? '').trim().toLowerCase();
    const listPrefix = `${namespace}/${input.prefix ?? ''}`;
    if (input.prefix) {
      memoryObjectKey(namespace, input.prefix.endsWith('/') ? `${input.prefix}keep` : input.prefix);
    }
    let startAfter = input.startAfter ? memoryObjectKey(namespace, input.startAfter) : undefined;
    const memories: MemoryRecord[] = [];
    let scanned = 0;
    let truncated = false;
    let cursor = startAfter;
    const scanCap = query ? SCAN_CAP : want;
    while (memories.length < want && scanned < scanCap) {
      const page = await this.client.listObjects({
        bucket: this.bucket,
        prefix: listPrefix,
        maxKeys: Math.min(50, scanCap - scanned),
        startAfter,
      });
      if (page.objects.length === 0) {
        truncated = false;
        break;
      }
      let index = 0;
      for (const object of page.objects) {
        scanned += 1;
        index += 1;
        cursor = object.key;
        const key = object.key.startsWith(`${namespace}/`) ? object.key.slice(namespace.length + 1) : object.key;
        try {
          const got = await this.client.getObject(this.bucket, object.key);
          if (got.text !== undefined) {
            const record = parseStored(namespace, key, got.text, got.lastModified ?? object.lastModified);
            if (matches(record, query)) {
              memories.push(record);
            }
          }
        } catch (err) {
          if (!(err instanceof S3dfsApiError) || err.status !== 404) {
            throw err;
          }
        }
        if (memories.length >= want || scanned >= scanCap) {
          truncated = index < page.objects.length || page.truncated;
          break;
        }
      }
      if (memories.length >= want || scanned >= scanCap || !page.truncated) {
        if (memories.length < want && scanned < scanCap) {
          truncated = false;
        }
        break;
      }
      startAfter = page.objects[page.objects.length - 1]?.key;
      if (!startAfter) {
        truncated = false;
        break;
      }
    }
    const nextKey = cursor?.startsWith(`${namespace}/`) ? cursor.slice(namespace.length + 1) : cursor;
    return {
      bucket: this.bucket,
      namespace,
      memories,
      truncated,
      nextToken: truncated ? nextKey : undefined,
    };
  }
}

function recordTime(now: () => Date): string {
  return now().toISOString();
}
