import { McpServer, ResourceTemplate } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { Variables } from '@modelcontextprotocol/sdk/shared/uriTemplate.js';
import { z } from 'zod';
import { S3dfsClient } from './client.ts';
import { S3dfsApiError } from './errors.ts';
import { AgentMemory } from './memory.ts';

const INSTRUCTIONS = [
  'This server is the agent interface for an existing S3DFS API. It does not store bytes itself.',
  'Start a turn with agent_brief. It returns the newest notes and cluster health in one call.',
  'memory_search reads one catalog object per namespace. memory_read loads the full note. memory_write replaces the same key.',
  'Object tools are the S3 API. Cluster tools are /_s3dfs/. Use them when the user asks for a bucket or for repair.',
  'put_object, get_object, and memory text stop at S3DFS_MCP_MAX_OBJECT_BYTES, 1 MiB unless configured otherwise.',
  'run_patrol may repair replicas, compact, flush, or scale up. It does not delete objects or scale down.',
].join(' ');

export interface MemoryOptions {
  bucket?: string;
  namespace?: string;
  now?: () => Date;
}

function textResult(value: unknown): { content: [{ type: 'text'; text: string }] } {
  return { content: [{ type: 'text', text: JSON.stringify(value, null, 2) }] };
}

function toolError(err: unknown): { isError: true; content: [{ type: 'text'; text: string }] } {
  const status = err instanceof S3dfsApiError ? err.status : 500;
  const code = err instanceof S3dfsApiError ? err.code : 'Error';
  const message = err instanceof Error ? err.message : String(err);
  return { isError: true, content: [{ type: 'text', text: JSON.stringify({ ok: false, status, code, message }) }] };
}

function one(value: string | string[] | undefined): string {
  return Array.isArray(value) ? (value[0] ?? '') : (value ?? '');
}

function str(args: Record<string, unknown>, name: string): string {
  const value = args[name];
  return typeof value === 'string' ? value : '';
}

function optStr(args: Record<string, unknown>, name: string): string | undefined {
  const value = args[name];
  return typeof value === 'string' ? value : undefined;
}

function optNum(args: Record<string, unknown>, name: string): number | undefined {
  const value = args[name];
  return typeof value === 'number' ? value : undefined;
}

function metadataOf(args: Record<string, unknown>): Record<string, string> | undefined {
  const value = args.metadata;
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    return undefined;
  }
  const metadata: Record<string, string> = {};
  for (const [key, item] of Object.entries(value)) {
    if (typeof item === 'string') {
      metadata[key] = item;
    }
  }
  return metadata;
}

async function resourceBody(uri: URL, load: () => Promise<unknown>): Promise<{ contents: { uri: string; mimeType: string; text: string }[] }> {
  try {
    const body = await load();
    return { contents: [{ uri: uri.href, mimeType: 'application/json', text: JSON.stringify(body, null, 2) }] };
  } catch (err) {
    throw new Error(err instanceof Error ? err.message : String(err));
  }
}

const readOnly = { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: true };
const write = { readOnlyHint: false, destructiveHint: false, idempotentHint: true, openWorldHint: true };
const remove = { readOnlyHint: false, destructiveHint: true, idempotentHint: true, openWorldHint: true };

export function createS3dfsMcpServer(client: S3dfsClient, memoryOptions: MemoryOptions = {}): McpServer {
  const memory = new AgentMemory(client, memoryOptions.bucket ?? 'agent-memory', memoryOptions.namespace ?? 'default', memoryOptions.now);
  const server = new McpServer({ name: 's3dfs', version: '0.1.0' }, { instructions: INSTRUCTIONS });

  const tool = (
    name: string,
    description: string,
    inputSchema: Record<string, z.ZodType>,
    annotations: { readOnlyHint: boolean; destructiveHint: boolean; idempotentHint: boolean; openWorldHint: boolean },
    run: (args: Record<string, unknown>) => Promise<unknown>,
  ): void => {
    server.registerTool(name, { description, inputSchema, annotations }, async (args) => {
      try {
        return textResult(await run(args as Record<string, unknown>));
      } catch (err) {
        return toolError(err);
      }
    });
  };

  tool('list_buckets', 'GET /. List buckets on the S3 API.', {}, readOnly, () => client.listBuckets());
  tool(
    'create_bucket',
    'PUT /{bucket}. Create a bucket. The name is DNS-style.',
    { bucket: z.string().describe('Bucket name') },
    write,
    (args) => client.createBucket(str(args, 'bucket')),
  );
  tool(
    'delete_bucket',
    'DELETE /{bucket}. Delete an empty bucket. A bucket that still has objects returns BucketNotEmpty.',
    { bucket: z.string().describe('Bucket name') },
    { ...remove, idempotentHint: false },
    (args) => client.deleteBucket(str(args, 'bucket')),
  );
  tool(
    'list_objects',
    'GET /{bucket}. List object keys. Prefix and delimiter match the S3 API. At most 1000 keys.',
    {
      bucket: z.string(),
      prefix: z.string().optional(),
      delimiter: z.string().optional(),
      maxKeys: z.number().int().min(1).max(1000).optional(),
      startAfter: z.string().optional(),
    },
    readOnly,
    (args) =>
      client.listObjects({
        bucket: str(args, 'bucket'),
        prefix: optStr(args, 'prefix'),
        delimiter: optStr(args, 'delimiter'),
        maxKeys: optNum(args, 'maxKeys'),
        startAfter: optStr(args, 'startAfter'),
      }),
  );
  tool(
    'put_object',
    'PUT /{bucket}/{key}. Send exactly one of text or base64. The body must fit in S3DFS_MCP_MAX_OBJECT_BYTES. metadata becomes x-amz-meta-* headers.',
    {
      bucket: z.string(),
      key: z.string(),
      text: z.string().optional().describe('UTF-8 object body'),
      base64: z.string().optional().describe('Base64 object body'),
      metadata: z.record(z.string(), z.string()).optional(),
    },
    write,
    (args) =>
      client.putObject({
        bucket: str(args, 'bucket'),
        key: str(args, 'key'),
        text: optStr(args, 'text'),
        base64: optStr(args, 'base64'),
        metadata: metadataOf(args),
      }),
  );
  tool(
    'get_object',
    'HEAD then GET /{bucket}/{key}. UTF-8 bodies come back as text. Other bodies come back as base64. Objects over the MCP size limit are refused before the body is returned.',
    { bucket: z.string(), key: z.string() },
    readOnly,
    (args) => client.getObject(str(args, 'bucket'), str(args, 'key')),
  );
  tool(
    'head_object',
    'HEAD /{bucket}/{key}. Returns size, ETag, and user metadata without the body. ETag is CRC32, not MD5.',
    { bucket: z.string(), key: z.string() },
    readOnly,
    (args) => client.headObject(str(args, 'bucket'), str(args, 'key')),
  );
  tool(
    'delete_object',
    'DELETE /{bucket}/{key}. Removes one object.',
    { bucket: z.string(), key: z.string() },
    remove,
    (args) => client.deleteObject(str(args, 'bucket'), str(args, 'key')),
  );
  tool(
    'delete_objects',
    'POST /{bucket}?delete. Delete up to 1000 keys in one S3 multi-object delete.',
    {
      bucket: z.string(),
      keys: z.array(z.string()).min(1).max(1000),
      quiet: z.boolean().optional(),
    },
    remove,
    (args) => client.deleteObjects(str(args, 'bucket'), Array.isArray(args.keys) ? args.keys.filter((key) => typeof key === 'string') : [], args.quiet === true),
  );
  tool(
    'copy_object',
    'PUT /{bucket}/{key} with x-amz-copy-source. Copies one object inside this S3DFS API.',
    {
      sourceBucket: z.string(),
      sourceKey: z.string(),
      bucket: z.string(),
      key: z.string(),
    },
    write,
    (args) =>
      client.copyObject({
        sourceBucket: str(args, 'sourceBucket'),
        sourceKey: str(args, 'sourceKey'),
        bucket: str(args, 'bucket'),
        key: str(args, 'key'),
      }),
  );

  tool(
    'agent_brief',
    'Start of an agent turn. Returns the newest notes in the namespace and GET /_s3dfs/health. One catalog read plus the health endpoint.',
    { namespace: z.string().optional() },
    readOnly,
    (args) => memory.brief(optStr(args, 'namespace')),
  );
  tool(
    'memory_write',
    'Remember one fact. Writes the note object and updates the namespace catalog. The same key is replaced. Default bucket agent-memory, default namespace default.',
    {
      key: z.string().describe('Stable name for this note'),
      text: z.string().describe('The fact to remember'),
      namespace: z.string().optional().describe('Agent or topic. Lowercase letters, digits, and hyphens'),
      tags: z.array(z.string()).max(16).optional(),
    },
    write,
    (args) =>
      memory.write({
        key: str(args, 'key'),
        text: str(args, 'text'),
        namespace: optStr(args, 'namespace'),
        tags: Array.isArray(args.tags) ? args.tags.filter((tag): tag is string => typeof tag === 'string') : undefined,
      }),
  );
  tool(
    'memory_read',
    'Recall one note by key. GET the object in the memory bucket. A missing note returns found: false.',
    {
      key: z.string(),
      namespace: z.string().optional(),
    },
    readOnly,
    (args) => memory.read({ key: str(args, 'key'), namespace: optStr(args, 'namespace') }),
  );
  tool(
    'memory_search',
    'Find notes from the namespace catalog, newest first. query matches key, preview, short text, and tags. A hit without text needs memory_read. Pass nextToken as startAfter to continue.',
    {
      query: z.string().optional(),
      namespace: z.string().optional(),
      prefix: z.string().optional(),
      limit: z.number().int().min(1).max(50).optional(),
      startAfter: z.string().optional(),
    },
    readOnly,
    (args) =>
      memory.search({
        query: optStr(args, 'query'),
        namespace: optStr(args, 'namespace'),
        prefix: optStr(args, 'prefix'),
        limit: optNum(args, 'limit'),
        startAfter: optStr(args, 'startAfter'),
      }),
  );
  tool(
    'memory_delete',
    'Forget one note. DELETE /{memory-bucket}/{namespace}/{key}.',
    {
      key: z.string(),
      namespace: z.string().optional(),
    },
    remove,
    (args) => memory.remove({ key: str(args, 'key'), namespace: optStr(args, 'namespace') }),
  );

  tool('get_health', 'GET /_s3dfs/health. httpStatus 503 means the API is up and the cluster is not ready.', {}, readOnly, () => client.health());
  tool('get_stats', 'GET /_s3dfs/stats. Layout, lost objects, and block stats.', {}, readOnly, () => client.stats());
  tool('get_cluster', 'GET /_s3dfs/cluster. Block and index stats for the cluster.', {}, readOnly, () => client.cluster());
  tool('get_metrics', 'GET /_s3dfs/metrics. API request counters.', {}, readOnly, () => client.metrics());
  tool('get_modules', 'GET /_s3dfs/modules. Patrol snapshot. Requires S3DFS_PATROL_TOKEN when the API has one.', {}, readOnly, () => client.modules());
  tool('get_decisions', 'GET /_s3dfs/decisions. Latest patrol findings and the actions already taken.', {}, readOnly, () => client.decisions());
  tool('flush', 'POST /_s3dfs/flush. Ask block nodes to flush dirty buffers.', {}, write, () => client.flush());
  tool('compact', 'POST /_s3dfs/compact. Rewrite live records and drop holes left by deletes.', {}, write, () => client.compact());
  tool('repair', 'POST /_s3dfs/repair. Copy objects whose live replica count is short. Lost objects are reported, not rebuilt.', {}, write, () => client.repair());
  tool(
    'run_patrol',
    'POST /_s3dfs/patrol. Run one rule patrol. It may repair, compact, flush, and scale up when a scale-up script is configured. It does not delete objects, restart processes, or scale down.',
    {},
    { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
    () => client.patrol(),
  );

  const jsonResource = (name: string, uri: string, description: string, load: () => Promise<unknown>): void => {
    server.registerResource(name, uri, { description, mimeType: 'application/json' }, (resourceUri) => resourceBody(resourceUri, load));
  };
  jsonResource('health', 's3dfs://health', 'GET /_s3dfs/health', () => client.health());
  jsonResource('stats', 's3dfs://stats', 'GET /_s3dfs/stats', () => client.stats());
  jsonResource('cluster', 's3dfs://cluster', 'GET /_s3dfs/cluster', () => client.cluster());
  jsonResource('metrics', 's3dfs://metrics', 'GET /_s3dfs/metrics', () => client.metrics());
  jsonResource('modules', 's3dfs://modules', 'GET /_s3dfs/modules', () => client.modules());
  jsonResource('decisions', 's3dfs://decisions', 'GET /_s3dfs/decisions', () => client.decisions());
  jsonResource('buckets', 's3dfs://buckets', 'GET /. Bucket list from the S3 API.', () => client.listBuckets());
  jsonResource('memory', 's3dfs://memory', 'Notes in the default memory namespace.', () => memory.search({ limit: 20 }));
  server.registerResource(
    'bucket-objects',
    new ResourceTemplate('s3dfs://buckets/{bucket}/objects', { list: undefined }),
    { description: 'GET /{bucket}?max-keys=100. First page of object keys.', mimeType: 'application/json' },
    (uri, variables: Variables) => resourceBody(uri, () => client.listObjects({ bucket: one(variables.bucket), maxKeys: 100 })),
  );
  server.registerResource(
    'memory-namespace',
    new ResourceTemplate('s3dfs://memory/{namespace}', { list: undefined }),
    { description: 'Notes in one memory namespace. Each note is an object in the memory bucket.', mimeType: 'application/json' },
    (uri, variables: Variables) => resourceBody(uri, () => memory.search({ namespace: one(variables.namespace), limit: 20 })),
  );

  server.registerPrompt(
    'review-cluster',
    { description: 'Ask for an operator summary of health, capacity, and the latest patrol brief.' },
    async () => ({
      messages: [
        {
          role: 'user',
          content: {
            type: 'text',
            text: [
              'Read s3dfs://health, s3dfs://stats, s3dfs://modules, and s3dfs://decisions.',
              'Say whether the cluster can accept writes, which block nodes are down, whether any objects are lost, and which patrol actions already ran.',
              'Do not delete objects or run scale-down.',
            ].join(' '),
          },
        },
      ],
    }),
  );
  server.registerPrompt(
    'use-memory',
    { description: 'Recall durable notes from S3DFS before answering, and write facts that should outlive this conversation.' },
    async () => ({
      messages: [
        {
          role: 'user',
          content: {
            type: 'text',
            text: [
              'Call agent_brief at the start of a turn. Use memory_search when the brief is not enough, and memory_read when a hit has no text.',
              'When a fact should still be true next session, call memory_write with a stable key.',
              'Use a namespace per agent or topic. Do not store credentials, signing keys, or whole object bodies.',
            ].join(' '),
          },
        },
      ],
    }),
  );

  return server;
}
