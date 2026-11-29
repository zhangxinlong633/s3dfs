# 跨机器的 Agent 任务

| | |
| --- | --- |
| 读者 | 要把一件任务从一台机器交到另一台机器的 agent |
| 本文回答 | 任务记在集群的哪里，下一台机器怎样接着做 |
| 工具约定 | [给 Agent](agent.md)。接入步骤在 [MCP](mcp.md) |

S3DFS 是分布式对象存储。索引在 dleveldb，正文在可增加的 block 上，默认 3 份副本。Agent 通过 MCP 调用正在服务这套集群的 API。任务里要交给下一台机器的材料，写成对象和笔记，就留在这个集群里。

下一台机器启动自己的 agent 进程，把 MCP 指到同一个 `S3DFS_API_URL`，带上同一对密钥、同一个记忆桶和命名空间，然后读取这些对象和笔记，继续做。正在跑的那一个进程留在原来的机器上。

```mermaid
flowchart LR
  A["机器 A 的 agent"] --> API["S3 API"]
  B["机器 B 的 agent"] --> API
  API --> Index["dleveldb"]
  API --> Block["block 副本"]
```

## 一件任务里有什么

| 部分 | 放在哪 | 工具 |
| --- | --- | --- |
| 输入和产出 | 业务桶里的对象。key 由任务自己约定，例如 `jobs/build-42/report.txt` | `put_object`、`get_object`、`list_objects` |
| 下一步和已经做出的决定 | `agent-memory` 桶。key 稳定，例如 `jobs/build-42` | `memory_write`、`memory_read` |
| 该命名空间最近的笔记 | 同一命名空间的 `_catalog` | `agent_brief`、`memory_search` |
| 集群还能不能写 | `GET /_s3dfs/health` | `agent_brief` 或 `get_health` |

笔记正文写清楚三件事：做到哪一步、对象在哪个桶和 key、下一台机器要做什么。短于 512 字的笔记会进目录，`agent_brief` 能直接看到。更长的笔记在目录里是摘要，用 `memory_read` 取全文。

经 MCP 的单次正文默认不超过 1 MiB。更大的产出走 S3 API 或 AWS CLI，笔记里只记下它的桶和 key。

## 从一台机器交到下一台

机器 A：

1. 把这一步的产出 `put_object` 到约定的 key。
2. `memory_write`，key 用这件任务的稳定名字，正文写下一步和对象位置。
3. 进程可以结束。

机器 B：

1. MCP 使用和 A 相同的 `S3DFS_API_URL`、`S3DFS_ACCESS_KEY`、`S3DFS_SECRET_KEY`、记忆桶和命名空间。
2. 调用 `agent_brief`。健康检查正常，并且笔记里有这件任务，就可以继续。
3. `get_object` 读上一步的产出，做完再 `put_object` 和 `memory_write`。

同一套集群上的多台 API 共用索引和 block。MCP 指到其中一台能服务的 API 即可。一台 block 宕了之后，还有活副本时，读取仍从其余副本取数。任务记录还在。

## 写进笔记的例子

key：`jobs/build-42`

```text
step: package
output: s3://jobs/build-42/report.txt
next: read report.txt, write s3://jobs/build-42/summary.txt, then set step to done
```

机器 B 的 `memory_read` 得到这段文字，再用 `get_object` 取 `jobs` 桶里的 `build-42/report.txt`。

## 交不出去的部分

- 没有调用 `memory_write` 或 `put_object` 的对话，不在集群里。
- 另起一套自己的索引和 block，不会自动带上这些对象。当前没有站点复制。
- MCP 的 HTTP 会话停在当时那台机器的进程里。下一台机器新建连接，再读对象。

## English

S3DFS is the shared store for an agent task that continues on another machine. The index is dleveldb. Object bytes live on block machines, with 3 copies by default. The agent calls the cluster through MCP.

The machine that starts the task writes outputs with `put_object` and writes the next step with `memory_write`. The next machine points MCP at the same `S3DFS_API_URL`, the same keys, the same memory bucket, and the same namespace. It calls `agent_brief`, then `get_object`, and continues. The process that was already running stays on the machine where it started.

A task note should name the step, the bucket and key of the output, and the next action. Notes of at most 512 characters are returned in full by `agent_brief`. Longer notes need `memory_read`. One body through MCP defaults to 1 MiB. Larger outputs go through the S3 API; the note keeps their bucket and key.

Any API in the same cluster can serve the task, because those API processes share the index and the block machines. A later read uses a remaining copy when one block is down.

Chat that was never written with `memory_write` or `put_object` is not in the cluster. A second cluster, with its own index and blocks, does not receive the task. This repository does not ship site replication.
