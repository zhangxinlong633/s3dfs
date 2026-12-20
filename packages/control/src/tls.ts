import fs from 'node:fs';

/** 节点之间双向 TLS 用的证书、私钥和信任的 CA（PEM 内容）。 */
export type TlsMaterial = { cert: string; key: string; ca: string };

let cached: { key: string; tls: TlsMaterial | undefined } | undefined;

/**
 * S3DFS_TLS_CERT、S3DFS_TLS_KEY、S3DFS_TLS_CA 要么都配、要么都不配。都配了：
 * S3 口和块节点口只收持本集群 CA 所签证书的连接，本进程访问块节点和索引也带上自己的证书。
 */
export function s3dfsTls(env: NodeJS.ProcessEnv = process.env): TlsMaterial | undefined {
  const paths = { cert: env.S3DFS_TLS_CERT?.trim(), key: env.S3DFS_TLS_KEY?.trim(), ca: env.S3DFS_TLS_CA?.trim() };
  const cacheKey = `${paths.cert ?? ''}|${paths.key ?? ''}|${paths.ca ?? ''}`;
  if (cached?.key === cacheKey) {
    return cached.tls;
  }
  const given = Object.values(paths).filter(Boolean).length;
  if (given !== 0 && given !== 3) {
    throw new Error('S3DFS_TLS_CERT、S3DFS_TLS_KEY、S3DFS_TLS_CA 要一起配');
  }
  const tls =
    given === 3
      ? { cert: fs.readFileSync(paths.cert!, 'utf8'), key: fs.readFileSync(paths.key!, 'utf8'), ca: fs.readFileSync(paths.ca!, 'utf8') }
      : undefined;
  cached = { key: cacheKey, tls };
  return tls;
}

export function peerScheme(): 'http' | 'https' {
  return s3dfsTls() ? 'https' : 'http';
}

/** 访问块节点和索引：开了 TLS 就带上本机证书（Bun 的 fetch 支持 tls 选项）。 */
export function peerFetch(url: string | URL | Request, init?: RequestInit): Promise<Response> {
  const tls = s3dfsTls();
  return fetch(url, tls ? ({ ...init, tls: { cert: tls.cert, key: tls.key, ca: tls.ca } } as RequestInit) : init);
}

/** 服务端：要求并校验客户端证书。 */
export function tlsServerOptions(tls: TlsMaterial) {
  return { cert: tls.cert, key: tls.key, ca: tls.ca, requestCert: true, rejectUnauthorized: true, minVersion: 'TLSv1.2' as const };
}
