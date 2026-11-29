import { randomUUID, timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { isInitializeRequest } from '@modelcontextprotocol/sdk/types.js';
import type { S3dfsConfig } from './config.ts';
import type { S3dfsClient } from './client.ts';
import { createS3dfsMcpServer } from './server.ts';

const MAX_SESSIONS = 128;
const IDLE_MS = 30 * 60 * 1000;

interface Session {
  transport: StreamableHTTPServerTransport;
  closeServer: () => Promise<void>;
  lastActive: number;
}

function header(req: IncomingMessage, name: string): string | undefined {
  const raw = req.headers[name];
  return Array.isArray(raw) ? raw[0] : raw;
}

function bearerOk(req: IncomingMessage, token: string | undefined): boolean {
  if (!token) {
    return true;
  }
  const given = Buffer.from(header(req, 'authorization') ?? '');
  const expected = Buffer.from(`Bearer ${token}`);
  if (given.length !== expected.length) {
    timingSafeEqual(expected, expected);
    return false;
  }
  return timingSafeEqual(given, expected);
}

function sendJson(res: ServerResponse, status: number, message: string, code = -32000): void {
  if (res.headersSent) {
    return;
  }
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify({ jsonrpc: '2.0', error: { code, message }, id: null }));
}

function readJson(req: IncomingMessage, maxBytes: number): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > maxBytes) {
        reject(new Error('MCP request body is too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      if (!raw) {
        resolve(undefined);
        return;
      }
      try {
        resolve(JSON.parse(raw) as unknown);
      } catch (err) {
        reject(err);
      }
    });
    req.on('error', reject);
  });
}

export interface RunningMcpHttp {
  port: number;
  close: () => Promise<void>;
}

/** Stateful Streamable HTTP on /mcp. Each session owns one MCP server and shares the S3 client. */
export function startMcpHttp(config: S3dfsConfig, client: S3dfsClient): Promise<RunningMcpHttp> {
  const sessions = new Map<string, Session>();
  const bodyLimit = Math.max(8 * 1024 * 1024, config.maxObjectBytes * 2);

  const drop = (sessionId: string, session: Session): void => {
    if (sessions.get(sessionId) === session) {
      sessions.delete(sessionId);
    }
  };

  const http = createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    if (url.pathname !== '/mcp') {
      sendJson(res, 404, 'Not found', -32001);
      return;
    }
    if (!bearerOk(req, config.mcpToken)) {
      sendJson(res, 401, 'Unauthorized');
      return;
    }
    const method = req.method ?? 'GET';
    try {
      if (method === 'POST') {
        await handlePost(req, res);
        return;
      }
      if (method === 'GET' || method === 'DELETE') {
        await handleSession(req, res);
        return;
      }
      sendJson(res, 405, 'Method not allowed');
    } catch (err) {
      sendJson(res, 400, err instanceof Error ? err.message : String(err));
    }
  });

  async function handlePost(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const body = await readJson(req, bodyLimit);
    const sessionId = header(req, 'mcp-session-id');
    const existing = sessionId ? sessions.get(sessionId) : undefined;
    if (existing) {
      existing.lastActive = Date.now();
      await existing.transport.handleRequest(req, res, body);
      return;
    }
    if (sessionId) {
      sendJson(res, 404, 'Session not found', -32001);
      return;
    }
    if (!isInitializeRequest(body)) {
      sendJson(res, 400, 'No valid session ID provided');
      return;
    }
    if (sessions.size >= MAX_SESSIONS) {
      sendJson(res, 503, 'Too many open sessions');
      return;
    }
    const mcp = createS3dfsMcpServer(client, {
      bucket: config.memoryBucket,
      namespace: config.memoryNamespace,
      now: config.now,
    });
    const transport = new StreamableHTTPServerTransport({
      sessionIdGenerator: () => randomUUID(),
      enableJsonResponse: true,
      onsessioninitialized: (id) => {
        sessions.set(id, { transport, closeServer: () => mcp.close(), lastActive: Date.now() });
      },
    });
    transport.onclose = () => {
      const id = transport.sessionId;
      if (!id) {
        return;
      }
      const session = sessions.get(id);
      if (session) {
        drop(id, session);
        void session.closeServer();
      }
    };
    await mcp.connect(transport);
    await transport.handleRequest(req, res, body);
  }

  async function handleSession(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const sessionId = header(req, 'mcp-session-id');
    if (!sessionId) {
      sendJson(res, 400, 'Missing session ID');
      return;
    }
    const session = sessions.get(sessionId);
    if (!session) {
      sendJson(res, 404, 'Session not found', -32001);
      return;
    }
    session.lastActive = Date.now();
    await session.transport.handleRequest(req, res);
  }

  const timer = setInterval(() => {
    const cutoff = Date.now() - IDLE_MS;
    for (const [id, session] of sessions) {
      if (session.lastActive < cutoff) {
        drop(id, session);
        void session.transport.close();
        void session.closeServer();
      }
    }
  }, 60_000);
  timer.unref();

  return new Promise((resolve, reject) => {
    http.once('error', reject);
    http.listen(config.mcpPort, config.mcpHost, () => {
      const address = http.address();
      const port = typeof address === 'object' && address ? address.port : config.mcpPort;
      resolve({
        port,
        close: async () => {
          clearInterval(timer);
          const open = [...sessions.entries()];
          sessions.clear();
          await Promise.all(open.map(async ([, session]) => {
            await session.transport.close();
            await session.closeServer();
          }));
          await new Promise<void>((done, fail) => {
            http.close((err) => (err ? fail(err) : done()));
            http.closeAllConnections();
          });
        },
      });
    });
  });
}
