import { S3dfsApiError } from './errors.ts';
import { assertBucket, assertNamespace } from './paths.ts';

export type McpTransport = 'stdio' | 'http';

export interface S3dfsConfig {
  apiUrl: string;
  accessKeyId?: string;
  secretAccessKey?: string;
  region: string;
  patrolToken?: string;
  transport: McpTransport;
  mcpHost: string;
  mcpPort: number;
  mcpToken?: string;
  maxObjectBytes: number;
  memoryBucket: string;
  memoryNamespace: string;
  now?: () => Date;
}

const DEFAULT_MAX_OBJECT_BYTES = 1024 * 1024;
const MAX_OBJECT_CAP = 16 * 1024 * 1024;

function requiredPair(env: NodeJS.ProcessEnv): { accessKeyId?: string; secretAccessKey?: string } {
  const accessKeyId = env.S3DFS_ACCESS_KEY?.trim() || undefined;
  const secretAccessKey = env.S3DFS_SECRET_KEY?.trim() || undefined;
  if (Boolean(accessKeyId) !== Boolean(secretAccessKey)) {
    throw new S3dfsApiError(500, 'InvalidConfig', 'S3DFS_ACCESS_KEY and S3DFS_SECRET_KEY must both be set, or both left unset');
  }
  return { accessKeyId, secretAccessKey };
}

function apiUrl(raw: string | undefined): string {
  const value = (raw ?? 'http://127.0.0.1:9000').replace(/\/$/, '');
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new S3dfsApiError(500, 'InvalidConfig', 'S3DFS_API_URL is not a URL');
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new S3dfsApiError(500, 'InvalidConfig', 'S3DFS_API_URL must be http or https');
  }
  if (url.pathname !== '/' && url.pathname !== '') {
    throw new S3dfsApiError(500, 'InvalidConfig', 'S3DFS_API_URL must not include a path');
  }
  if (url.username || url.password || url.search || url.hash) {
    throw new S3dfsApiError(500, 'InvalidConfig', 'S3DFS_API_URL must be only scheme, host, and port');
  }
  return url.origin;
}

function transport(raw: string | undefined): McpTransport {
  const value = (raw ?? 'stdio').trim().toLowerCase();
  if (value === 'stdio' || value === 'http') {
    return value;
  }
  throw new S3dfsApiError(500, 'InvalidConfig', 'S3DFS_MCP_TRANSPORT must be stdio or http');
}

function port(raw: string | undefined): number {
  if (raw === undefined || raw.trim() === '') {
    return 9011;
  }
  const value = Number(raw);
  if (!Number.isInteger(value) || value < 0 || value > 65535) {
    throw new S3dfsApiError(500, 'InvalidConfig', 'S3DFS_MCP_PORT must be an integer from 0 to 65535');
  }
  return value;
}

function maxObjectBytes(raw: string | undefined): number {
  if (raw === undefined || raw.trim() === '') {
    return DEFAULT_MAX_OBJECT_BYTES;
  }
  const value = Number(raw);
  if (!Number.isInteger(value) || value < 1 || value > MAX_OBJECT_CAP) {
    throw new S3dfsApiError(500, 'InvalidConfig', `S3DFS_MCP_MAX_OBJECT_BYTES must be an integer from 1 to ${MAX_OBJECT_CAP}`);
  }
  return value;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): S3dfsConfig {
  const keys = requiredPair(env);
  const region = (env.S3DFS_REGION ?? 'us-east-1').trim();
  if (!region) {
    throw new S3dfsApiError(500, 'InvalidConfig', 'S3DFS_REGION is empty');
  }
  const host = (env.S3DFS_MCP_HOST ?? '127.0.0.1').trim();
  if (!host) {
    throw new S3dfsApiError(500, 'InvalidConfig', 'S3DFS_MCP_HOST is empty');
  }
  const memoryBucket = (env.S3DFS_MEMORY_BUCKET ?? 'agent-memory').trim();
  assertBucket(memoryBucket);
  const memoryNamespace = (env.S3DFS_MEMORY_NAMESPACE ?? 'default').trim();
  assertNamespace(memoryNamespace);
  return {
    apiUrl: apiUrl(env.S3DFS_API_URL),
    accessKeyId: keys.accessKeyId,
    secretAccessKey: keys.secretAccessKey,
    region,
    patrolToken: env.S3DFS_PATROL_TOKEN?.trim() || undefined,
    transport: transport(env.S3DFS_MCP_TRANSPORT),
    mcpHost: host,
    mcpPort: port(env.S3DFS_MCP_PORT),
    mcpToken: env.S3DFS_MCP_TOKEN?.trim() || undefined,
    maxObjectBytes: maxObjectBytes(env.S3DFS_MCP_MAX_OBJECT_BYTES),
    memoryBucket,
    memoryNamespace,
  };
}
