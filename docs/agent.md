# 给 Agent 用的 S3DFS

| | |
| --- | --- |
| 读者 | 要在这套集群上读写对象、留下记忆、或从另一台机器接着干的 agent |
| 本文回答 | 数据在哪、换环境以后还在不在、先调哪个工具 |
| 任务怎么交接 | [跨机器的任务](agent-task.md) |

S3DFS 是一套分布式对象存储。索引在 dleveldb，正文在可增加的 block 机器上，默认 3 份副本。Agent 不另拿一份盘。它通过 [MCP](mcp.md) 调用已经在跑的 S3 API（默认 `:9000`）。写进去的对象和笔记留在集群里。换一台能访问同一套 API 的机器，用同一对密钥、同一个桶和同一个命名空间，就能接着读。

```mermaid
flowchart LR
  Agent["Agent"] --> Mcp["MCP"]
  Mcp --> API["S3 API"]
  API --> Index["dleveldb"]
  API --> Block["block 副本"]
```

## 换环境以后还在

下面这些跟着集群走，不跟着某一次 MCP 进程走：

| 留下的 | 放在哪 |
| --- | --- |
| 业务对象 | 调用时指定的桶。`put_object` / `get_object` / `list_objects` |
| Agent 笔记 | 桶 `agent-memory`（`S3DFS_MEMORY_BUCKET`）。一条笔记一个对象，key 是 `{namespace}/{key}` |
| 笔记目录 | 同一命名空间下的 `_catalog`。`memory_search` 和 `agent_brief` 只读这一份 |

接着用时对齐这四项：`S3DFS_API_URL`、`S3DFS_ACCESS_KEY`、`S3DFS_SECRET_KEY`、记忆桶和命名空间。HTTP 会话断了没有关系，新进程再连上，然后 `memory_read` 或 `get_object`。

另起一套自己的索引和 block，不会自动带上这些数据。当前没有站点复制。没有调用 `memory_write` 的对话内容也不会留下。

## 先调这些工具

一轮开始先 `agent_brief`。它返回该命名空间最新的笔记，以及 `GET /_s3dfs/health`。

| 工具 | 何时用 |
| --- | --- |
| `agent_brief` | 回合开头。笔记摘要加集群健康 |
| `memory_search` | 按 key、摘要、短正文、标签在目录里找。短于 512 字的笔记带全文 |
| `memory_read` | 目录里没有全文时，按 key 读完整笔记。没有这条时 `found` 为 false |
| `memory_write` | 记下下次还要用的事实。同一个 key 覆盖 |
| `memory_delete` | 忘掉一条，并从目录去掉 |
| `list_objects` / `get_object` / `put_object` | 读写业务桶。经 MCP 的单次正文默认不超过 1 MiB |
| `get_health` / `get_stats` / `repair` | 看集群、补活副本不足的对象 |

笔记 key 用稳定的名字，例如 `layout` 或 `user-preference`。命名空间按 agent 或话题分开，默认 `default`，只允许小写字母、数字和 `-`。不要把访问密钥、签名密钥或整段对象正文写进笔记。不要用 `_` 开头的 key，那是目录保留的。

`run_patrol` 会按规则修复、compact、flush，并在配置了扩容脚本时扩容。它不删除对象，也不缩容。

## 接上

API 已经在听：

```bash
export S3DFS_API_URL=http://127.0.0.1:9000
export S3DFS_ACCESS_KEY=访问密钥
export S3DFS_SECRET_KEY=秘密密钥
export S3DFS_PATROL_TOKEN=巡检令牌
pnpm mcp
```

Cursor 一类本机客户端用 stdio。在仓库根目录：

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
        "S3DFS_PATROL_TOKEN": "巡检令牌",
        "S3DFS_MEMORY_NAMESPACE": "default"
      }
    }
  }
}
```

压缩包里把参数换成 `/opt/s3dfs/mcp/main.js`。给另一台机器用 HTTP 时：

```bash
export S3DFS_MCP_TRANSPORT=http
export S3DFS_MCP_HOST=0.0.0.0
export S3DFS_MCP_TOKEN=local-token
pnpm mcp
```

客户端连接 `http://<主机>:9011/mcp`，请求头 `Authorization: Bearer local-token`。默认只听 `127.0.0.1`。

工具、变量和校验步骤的全文在 [MCP](mcp.md)。

## English

S3DFS is a distributed object store. An agent reaches it through the MCP server in `apps/mcp`, which calls the S3 API already serving the cluster. Objects and notes stay in that cluster. A later process on another machine continues the same work when it uses the same API URL, the same access keys, the same memory bucket, and the same namespace.

Call `agent_brief` at the start of a turn. It returns the newest notes for the namespace and `GET /_s3dfs/health`. Use `memory_search` to look up the catalog, `memory_read` when a hit has no full text, and `memory_write` for a fact that should still be there next session. Use `list_objects`, `get_object`, and `put_object` for ordinary buckets. One MCP body defaults to 1 MiB.

Notes live in the bucket `agent-memory` unless `S3DFS_MEMORY_BUCKET` says otherwise. The object key is `{namespace}/{key}`. Each namespace also has a `_catalog` object, so search reads one object instead of every note. Keys that start with `_` are reserved. Do not store credentials or whole object bodies in a note.

A second S3DFS cluster, with its own index and block machines, does not receive these objects. This repository does not ship site replication. Chat text that was never passed to `memory_write` is not stored.

```bash
export S3DFS_API_URL=http://127.0.0.1:9000
export S3DFS_ACCESS_KEY=...
export S3DFS_SECRET_KEY=...
export S3DFS_PATROL_TOKEN=...
pnpm mcp
```

Point a local MCP client at `bun apps/mcp/src/main.ts` from the repository root. A release archive uses `bun /opt/s3dfs/mcp/main.js`. Set `S3DFS_MCP_TRANSPORT=http` and `S3DFS_MCP_TOKEN` before any client on another machine connects to `:9011/mcp`.

The tool tables and environment variables are in [MCP](mcp.md).
