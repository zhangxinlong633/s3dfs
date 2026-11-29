# S3DFS MCP

| | |
| --- | --- |
| 读者 | 要把 MCP 客户端接到已经跑起来的 S3DFS 的人 |
| 本文回答 | 进程放在哪、工具对应哪条现有 API、怎么启动、怎么验证 |
| Agent 先读 | [给 Agent](agent.md)：先调哪个工具，换一台机器以后笔记和对象还在不在 |
| 任务怎么交接 | [跨机器的任务](agent-task.md)：产出和笔记怎样留在集群里，下一台机器怎样接着做 |

MCP 进程是 `apps/mcp`。它和巡检一样，只通过 HTTP 访问 Nest API（默认 `:9000`）。对象读写走 S3 路径，集群状态和修复走 `/_s3dfs/`。这个进程不打开 C 引擎，不写 dleveldb，也不在写入路径上。

```mermaid
flowchart LR
  Agent["MCP 客户端"] --> Mcp["apps/mcp"]
  Mcp --> API["S3 API :9000"]
  API --> Index["dleveldb"]
  API --> Block["block"]
```

API 没启动时，工具会失败。存储仍由 API 完成。

## 启动

开发机先按 [README](../README.zh-CN.md#开始使用) 把索引和 API 跑起来。然后：

```bash
export S3DFS_API_URL=http://127.0.0.1:9000
export S3DFS_ACCESS_KEY=访问密钥
export S3DFS_SECRET_KEY=秘密密钥
export S3DFS_PATROL_TOKEN=巡检令牌
pnpm mcp
```

`pnpm dev:api` 没配密钥时，上面三个凭证都可以不设，API 不鉴权。两个密钥必须同时设置，或同时不设。只设巡检令牌时，管理接口带 `x-s3dfs-patrol-token`；对象接口仍按 API 的规则，密钥开着就要 SigV4。

压缩包里的入口是 `bun mcp/main.js`，环境变量相同。见 [使用说明](../deploy/使用说明.md)。

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `S3DFS_API_URL` | `http://127.0.0.1:9000` | 已经在听的 API。只写协议、主机和端口 |
| `S3DFS_ACCESS_KEY` / `S3DFS_SECRET_KEY` | 未设置 | 与 API 同一对。都设置时给每个请求签 SigV4 |
| `S3DFS_REGION` | `us-east-1` | 签名里的 region，要和 API 校验用的一致 |
| `S3DFS_PATROL_TOKEN` | 未设置 | 调用 `/_s3dfs/` 时放进 `x-s3dfs-patrol-token`。`modules`、`decisions`、`patrol` 在 API 配了令牌时必须带它 |
| `S3DFS_MCP_TRANSPORT` | `stdio` | `stdio` 或 `http` |
| `S3DFS_MCP_HOST` | `127.0.0.1` | HTTP 监听地址。给别的机器用时再改，并同时设置令牌 |
| `S3DFS_MCP_PORT` | `9011` | HTTP 端口。路径固定是 `/mcp` |
| `S3DFS_MCP_TOKEN` | 未设置 | HTTP 的 `Authorization: Bearer`。没设置时本机端口不检查这层令牌 |
| `S3DFS_MCP_MAX_OBJECT_BYTES` | `1048576` | 单次 put/get 和一条记忆正文的上限，最大 `16777216`。更大的对象用 S3 API |
| `S3DFS_MEMORY_BUCKET` | `agent-memory` | 记忆所在的桶。第一次写入时创建 |
| `S3DFS_MEMORY_NAMESPACE` | `default` | 默认命名空间。小写字母、数字和 `-` |

stdio 的标准输出只放 MCP 报文。日志在标准错误。

HTTP 是有会话的 Streamable HTTP，POST 返回 JSON。`GET /mcp` 仍可建立 SSE。旧的独立 SSE 传输没有做。会话停在内存里，空闲 30 分钟或进程退出后丢掉，最多 128 个。

```bash
export S3DFS_MCP_TRANSPORT=http
export S3DFS_MCP_TOKEN=local-token
pnpm mcp
```

## 接到客户端

stdio，适合 Cursor 这类本机客户端：

```json
{
  "mcpServers": {
    "s3dfs": {
      "command": "bun",
      "args": ["apps/mcp/src/main.ts"],
      "env": {
        "S3DFS_API_URL": "http://127.0.0.1:9000",
        "S3DFS_ACCESS_KEY": "访问密钥",
        "S3DFS_SECRET_KEY": "秘密密钥",
        "S3DFS_PATROL_TOKEN": "巡检令牌"
      }
    }
  }
}
```

在仓库根目录启动客户端，或把 `args` 换成 `main.ts` 的绝对路径。压缩包里把命令换成 `bun`，参数换成 `/opt/s3dfs/mcp/main.js`。

HTTP：

```json
{
  "mcpServers": {
    "s3dfs": {
      "url": "http://127.0.0.1:9011/mcp",
      "headers": { "Authorization": "Bearer local-token" }
    }
  }
}
```

## 工具

对象工具对应 S3 路径风格。ETag 是 CRC32。桶名用 DNS 风格：3 到 63 个小写字母、数字、`.` 或 `-`，不能含 `..`。对象 key 不能含空段、`.` 或 `..`，因为 URL 解析会把 `..` 和 `%2E%2E` 折叠到别的路径上。

| 工具 | API |
| --- | --- |
| `list_buckets` | `GET /` |
| `create_bucket` | `PUT /{bucket}` |
| `delete_bucket` | `DELETE /{bucket}`，桶非空时是 `BucketNotEmpty` |
| `list_objects` | `GET /{bucket}`，支持 `prefix`、`delimiter`、`maxKeys`、`startAfter` |
| `put_object` | `PUT /{bucket}/{key}`。`text` 和 `base64` 只能给一个。`metadata` 写成 `x-amz-meta-*` |
| `get_object` | 先 `HEAD` 再 `GET`。UTF-8 返回 `text`，其余返回 `base64`。超过上限直接拒绝，不把正文塞进 MCP |
| `head_object` | `HEAD /{bucket}/{key}` |
| `delete_object` | `DELETE /{bucket}/{key}` |
| `delete_objects` | `POST /{bucket}?delete`，最多 1000 个 key |
| `copy_object` | `PUT`，请求头 `x-amz-copy-source` |

集群工具对应已经存在的管理接口。`get_health` 在 API 返回 503 时仍把 JSON 交回来，`httpStatus` 是 503。

| 工具 | API |
| --- | --- |
| `get_health` | `GET /_s3dfs/health` |
| `get_stats` | `GET /_s3dfs/stats` |
| `get_cluster` | `GET /_s3dfs/cluster` |
| `get_metrics` | `GET /_s3dfs/metrics` |
| `get_modules` | `GET /_s3dfs/modules` |
| `get_decisions` | `GET /_s3dfs/decisions` |
| `flush` | `POST /_s3dfs/flush` |
| `compact` | `POST /_s3dfs/compact` |
| `repair` | `POST /_s3dfs/repair` |
| `run_patrol` | `POST /_s3dfs/patrol`。可能修复副本、compact、flush，并在配了扩容脚本时扩容。不删除对象，不缩容，不重启 |

记忆仍是 S3 对象。每个命名空间另有一个 `_catalog` 对象，记下 key、标签、摘要和较短的正文。`memory_search` 和 `agent_brief` 只读这一份目录，不再把每条笔记都下载一遍。目录更新带 `If-Match`，冲突时重试，避免两次写入互相丢掉条目。用户 key 不能以 `_` 开头。短于 512 字的笔记会把全文放进目录；更长的只留摘要，需要全文时再 `memory_read`。

`agent_brief` 一次返回该命名空间最新的笔记和 `GET /_s3dfs/health`，给一轮对话开头用。

| 工具 | API |
| --- | --- |
| `agent_brief` | 读 `{namespace}/_catalog`，再 `GET /_s3dfs/health` |
| `memory_write` | `PUT` 笔记，并更新 `_catalog`。同一个 key 会被覆盖 |
| `memory_read` | `GET` 这一条。没有这条笔记时返回 `found: false` |
| `memory_search` | 只读 `_catalog`，按 key、摘要、短正文和标签过滤 |
| `memory_delete` | `DELETE` 这一条，并从 `_catalog` 去掉 |

资源是只读的同一批 JSON：`s3dfs://health`、`s3dfs://stats`、`s3dfs://cluster`、`s3dfs://metrics`、`s3dfs://modules`、`s3dfs://decisions`、`s3dfs://buckets`、`s3dfs://memory`。`s3dfs://buckets/{bucket}/objects` 是该桶的第一页，最多 100 个 key。`s3dfs://memory/{namespace}` 是该命名空间的笔记。

提示词 `review-cluster` 让模型读健康、统计、模块和最近一次巡检，不删对象。`use-memory` 让模型先调用 `agent_brief`，需要全文时再 `memory_read`，并把要留给下次的事实写回去。

API 返回的 S3 错误会变成工具的 `isError` 结果，里面有 HTTP 状态、`Code` 和 `Message`。

## 这次没做

分片上传、预签名、Range、桶策略、生命周期、版本、CORS、网站、默认加密、通知、IAM、排空、维护、再平衡、桶配额和 scrub。这些接口 API 里有，MCP 没包。大对象继续用 AWS CLI 或 S3 API。缩容也不在这里，巡检本身也不做缩容。

## 验证

单元测试不需要把集群拉起来。签名测试直接调用 API 的 `verifySigV4` 和 `adminWriteAllowed`。往返测试把 MCP 客户端指到本进程里的 `handleS3`。

```bash
bun test apps/mcp/test apps/api/test/s3-rest.test.ts
```

API 已经在 `:9000` 时，可以用 HTTP 做一次手工检查。期望响应里有 `serverInfo`，响应头有 `mcp-session-id`：

```bash
export S3DFS_MCP_TRANSPORT=http S3DFS_MCP_TOKEN=local-token
pnpm mcp
```

另一个终端：

```bash
curl -sS -D- http://127.0.0.1:9011/mcp \
  -H 'content-type: application/json' \
  -H 'accept: application/json, text/event-stream' \
  -H 'authorization: Bearer local-token' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"curl","version":"0"}}}'
```

不带 `Authorization` 时应是 401。

## English

`apps/mcp` is a separate process. It signs HTTP calls to the S3 API and to `/_s3dfs/`. It does not open the block engine.

```bash
export S3DFS_API_URL=http://127.0.0.1:9000
export S3DFS_ACCESS_KEY=...
export S3DFS_SECRET_KEY=...
export S3DFS_PATROL_TOKEN=...
pnpm mcp
```

stdio is the default. HTTP is `S3DFS_MCP_TRANSPORT=http` on `127.0.0.1:9011/mcp`. Set `S3DFS_MCP_TOKEN` before binding any other host. Object tools map to path-style S3. Cluster tools map to the admin routes listed above. `agent_brief` returns the newest notes and cluster health. `memory_search` reads one catalog object per namespace. Notes stay in `agent-memory` (override with `S3DFS_MEMORY_BUCKET`). `put_object` and `get_object` stop at 1 MiB unless `S3DFS_MCP_MAX_OBJECT_BYTES` says otherwise. `run_patrol` can repair, compact, flush, and scale up. It does not delete objects.

Cursor stdio config uses `bun` and `apps/mcp/src/main.ts`. Release archives use `bun /opt/s3dfs/mcp/main.js`. HTTP clients use the URL `http://127.0.0.1:9011/mcp` and `Authorization: Bearer`.

```bash
bun test apps/mcp/test
```
