import 'reflect-metadata';
import type { IncomingMessage, Server, ServerResponse } from 'node:http';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { s3dfsTls, tlsServerOptions } from '@s3dfs/control';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { assertProductionAuth } from './s3/auth-gate';
import { openRequestBody } from './s3/body-stream';
import { errorXml } from './s3/s3.xml';

type RawRequest = IncomingMessage & { rawBody?: Buffer; bodyStream?: AsyncIterable<Buffer>; originalUrl?: string };

async function bootstrap() {
  try {
    assertProductionAuth();
  } catch (err) {
    console.error(err instanceof Error ? err.message : String(err));
    process.exit(1);
  }
  const tls = s3dfsTls();
  if (tls && process.env.S3DFS_STAGES === '1') {
    console.error('S3DFS_STAGES 的原生 S3 口不支持 TLS，开了 S3DFS_TLS_* 时不要开 S3DFS_STAGES');
    process.exit(1);
  }
  // 开了 TLS：S3 口只收持本集群 CA 所签证书的连接。
  const app = await NestFactory.create<NestExpressApplication>(AppModule, {
    bodyParser: false,
    ...(tls ? { httpsOptions: tlsServerOptions(tls) } : {}),
  });

  app.enableCors({ origin: true });
  app.enableShutdownHooks();

  app.use((req: RawRequest, res: ServerResponse, next: () => void) => {
    const method = req.method ?? 'GET';
    if (method !== 'PUT' && method !== 'POST' && method !== 'DELETE') {
      next();
      return;
    }
    const maxBytes = Number(process.env.S3DFS_MAX_OBJECT_BYTES ?? 1024 * 1024 * 1024);
    const pending = openRequestBody(req, maxBytes);
    void pending
      .then((opened) => {
        if ('body' in opened) {
          req.rawBody = opened.body;
        } else {
          req.rawBody = Buffer.alloc(0);
          req.bodyStream = opened.stream;
        }
        next();
      })
      .catch((err: unknown) => {
        const code = err && typeof err === 'object' && 'code' in err ? String(err.code) : '';
        if (code === 'ENTITY_TOO_LARGE') {
          const xml = errorXml('EntityTooLarge', 'Object is larger than S3DFS_MAX_OBJECT_BYTES');
          res.statusCode = 400;
          res.setHeader('Content-Type', 'application/xml');
          res.end(xml);
          return;
        }
        next();
      });
  });

  const staged = process.env.S3DFS_STAGES === '1';
  const port = Number(staged ? (process.env.S3DFS_STAGE_BACKEND ?? 9010) : (process.env.S3DFS_API_PORT ?? 9000));
  await app.listen(port, '0.0.0.0');
  const server = app.getHttpServer() as Server;
  const release = () => {
    server.closeAllConnections?.();
  };
  process.prependListener('SIGTERM', release);
  process.prependListener('SIGINT', release);
}

void bootstrap();
