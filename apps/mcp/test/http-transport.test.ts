import { describe, expect, test } from 'bun:test';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { S3dfsClient } from '../src/client.ts';
import { loadConfig } from '../src/config.ts';
import { startMcpHttp } from '../src/http.ts';

describe('Streamable HTTP', () => {
  test('a client can connect, list tools, and call the API', async () => {
    const api = new S3dfsClient(
      loadConfig({ S3DFS_API_URL: 'http://127.0.0.1:9000', S3DFS_MCP_TOKEN: 'local-token' }),
      async () => new Response('<ListAllMyBucketsResult><Buckets><Bucket><Name>logs</Name><CreationDate>2026-11-20T00:00:00.000Z</CreationDate></Bucket></Buckets></ListAllMyBucketsResult>'),
    );
    const running = await startMcpHttp({ ...loadConfig({ S3DFS_MCP_PORT: '0', S3DFS_MCP_TOKEN: 'local-token' }), transport: 'http' }, api);
    const url = new URL(`http://127.0.0.1:${running.port}/mcp`);
    const denied = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' });
    expect(denied.status).toBe(401);
    const client = new Client({ name: 'http-test', version: '0' });
    const transport = new StreamableHTTPClientTransport(url, { requestInit: { headers: { authorization: 'Bearer local-token' } } });
    try {
      await client.connect(transport);
      const tools = await client.listTools();
      expect(tools.tools.some((tool) => tool.name === 'list_buckets')).toBe(true);
      const listed = await client.callTool({ name: 'list_buckets', arguments: {} });
      const text = (listed.content as { text?: string }[])[0]?.text ?? '';
      expect(text).toContain('logs');
    } finally {
      await client.close();
      await running.close();
    }
  });
});
