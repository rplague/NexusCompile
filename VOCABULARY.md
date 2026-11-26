# Vocabulary

One concept, one word — in code, in logs, in documents. If a sentence needs a
second word for the same thing, the code is wrong, not the sentence.

| Concept | Word | Chinese | Forbidden synonyms |
|---|---|---|---|
| Immutable identity of one rustc invocation | `unit` | 单元 | action, task, job (as identity), bundle, 动作, 任务 |
| A file produced by a unit | `artifact` | 产物 | output, blob, file (for a produced file), 输出文件 |
| The inputs one unit needs | `plan` | 计划 | bundle, manifest (for a plan), 编译包, 清单 |
| One queued execution of a unit | `job` | 作业 | task, work item, 编译任务 |
| One capacity reservation | `lease` | 租约 | reservation (as a noun) |
| A unit of capacity | `slot` | 槽位 | — |
| Local index plus artifact storage | `cache` | 缓存 | result cache, 结果缓存, store (when naming it) |
| The side granting capacity | `provider` | 提供方 | server, worker, node |
| The side requesting compilation | `consumer` | 发起方 | client, requester |
| A network counterpart | `peer` | 对端 | node, remote host |
| The NexusNet connection layer | `backend` | 后端 | sidecar, 侧车, 边车 |
| The `<artifact>.nexus` file | `marker` | 标记 | sidecar, stamp |
| Pull bytes across nodes | `fetch` | 拉取 | get, download, pull, import |
| Push bytes across nodes | `put` | 推送 | upload, push, send |
| Ask this node's cache | `lookup` | 查询 | probe, check, has |

## Rules

- `fetch` only pulls, `put` only pushes, `store` writes to local storage, and
  `lookup` only asks the local cache. A direction has exactly one verb.
- A type name may be renamed freely: CBOR never encodes type names. A field
  name or an enum variant name is wire format; renaming one requires a
  protocol version bump.
- `result_cache_mb` stays as the configuration key in
  `/etc/nexuscompile/config.toml`. Everything else calls it the cache.
- Logs print `unit=<hash>`. Never `action=`, never `task=`.

`deploy/check-vocabulary.sh` enforces the list above.
