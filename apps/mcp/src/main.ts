import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { S3dfsClient } from './client.ts';
import { loadConfig } from './config.ts';
import { startMcpHttp } from './http.ts';
import { createS3dfsMcpServer } from './server.ts';

const config = loadConfig();
const client = new S3dfsClient(config);

if (config.transport === 'http') {
  const running = await startMcpHttp(config, client);
  console.error(`s3dfs mcp listening on http://${config.mcpHost}:${running.port}/mcp`);
} else {
  const server = createS3dfsMcpServer(client, {
    bucket: config.memoryBucket,
    namespace: config.memoryNamespace,
    now: config.now,
  });
  await server.connect(new StdioServerTransport());
}
