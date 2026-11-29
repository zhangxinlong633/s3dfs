import { describe, expect, test } from 'bun:test';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { S3dfsClient } from '../src/client.ts';
import { loadConfig } from '../src/config.ts';
import { createS3dfsMcpServer } from '../src/server.ts';

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });
}

async function connected(fetchImpl: typeof fetch): Promise<{ client: Client; close: () => Promise<void> }> {
  const api = new S3dfsClient(loadConfig({ S3DFS_API_URL: 'http://127.0.0.1:9000' }), fetchImpl);
  const mcp = createS3dfsMcpServer(api);
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  const client = new Client({ name: 'test', version: '0' });
  await mcp.connect(serverTransport);
  await client.connect(clientTransport);
  return {
    client,
    close: async () => {
      await client.close();
      await mcp.close();
    },
  };
}

function textOf(result: { content: unknown }): string {
  const content = result.content as { type: string; text?: string }[];
  return content.find((item) => item.type === 'text')?.text ?? '';
}

describe('MCP tools', () => {
  test('lists the object and cluster tools and reads a bucket through the client', async () => {
    const seen: string[] = [];
    const session = await connected(async (input) => {
      seen.push(String(input));
      return new Response('<ListAllMyBucketsResult><Buckets><Bucket><Name>logs</Name><CreationDate>2026-11-20T00:00:00.000Z</CreationDate></Bucket></Buckets></ListAllMyBucketsResult>');
    });
    try {
      const tools = await session.client.listTools();
      const names = tools.tools.map((tool) => tool.name);
      expect(names).toContain('put_object');
      expect(names).toContain('get_health');
      expect(names).toContain('run_patrol');
      const listed = await session.client.callTool({ name: 'list_buckets', arguments: {} });
      expect(textOf(listed)).toContain('"name": "logs"');
      expect(seen[0]).toBe('http://127.0.0.1:9000/');
      const resources = await session.client.listResources();
      expect(resources.resources.map((item) => item.uri)).toContain('s3dfs://health');
    } finally {
      await session.close();
    }
  });

  test('returns an S3 error as a tool error', async () => {
    const session = await connected(async () => jsonResponse(401, {}));
    try {
      const result = await session.client.callTool({ name: 'get_stats', arguments: {} });
      expect(result.isError).toBe(true);
      expect(textOf(result)).toContain('AccessDenied');
    } finally {
      await session.close();
    }
  });

  test('reads a bucket object resource', async () => {
    const session = await connected(async () => new Response(`<?xml version="1.0"?><ListBucketResult><Name>logs</Name><Prefix></Prefix><IsTruncated>false</IsTruncated><Contents><Key>a.txt</Key><Size>1</Size><ETag>"00000001"</ETag><LastModified>2026-11-20T00:00:00.000Z</LastModified></Contents></ListBucketResult>`));
    try {
      const read = await session.client.readResource({ uri: 's3dfs://buckets/logs/objects' });
      expect(read.contents[0]?.text).toContain('a.txt');
    } finally {
      await session.close();
    }
  });
});
