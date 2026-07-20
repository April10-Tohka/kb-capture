# kb-capture 表结构与 Kafka Topic 清单（inventory）

> 生成日期：2026-07-20。基于实读代码（非仅文档）。
> 最近一次清理：删除了未使用的 `retry_scheduled` 状态与 Go `scheduler.go`（重试实际走 Kafka `article.tasks.retry` topic）。

## 1. 数据库表（5 张 + 4 枚举）

| 表 | 用途 | 关键列 | 迁移 |
|---|---|---|---|
| `tasks` | 摄取队列 + 生命周期账本（本地消息表） | `url_hash`(唯一), `status`, `retry_count`, `payload jsonb`, `next_attempt_at` | `0001` |
| `notes` | 规范笔记（**PG 权威源**） | `task_id`(唯一FK→tasks), `markdown`, `tags[]`, `feishu_url`, `obsidian_path`, `sync_feishu_status`/`sync_obsidian_status`, `rag_status`, `updated_at`(`0002`) | `0001`+`0002` |
| `chunks` | RAG 切片（向量在 Qdrant，本表存文本分块 + `qdrant_id` 引用） | `note_id`(FK cascade), `chunk_index`, `content`, `qdrant_id`(`0003` 由 `milvus_id` 改名), `chunk_type`/`heading`(`0004`) | `0001`+`0003`+`0004` |
| `outbox` | Transactional Outbox（与 tasks 同事务写，relay 投递） | `topic`, `key`(=url_hash), `payload jsonb`, `status`(pending/sent) | `0001` |
| `processed_commands` | 飞书命令幂等去重账本 | `message_id`(PK), `chat_id`, `command`, `args`, `status`, `error`, `replied_at` | `0005_processed_commands` |

枚举（`0001` 用 `DO $$` 块创建，因 PG 不支持 `CREATE TYPE IF NOT EXISTS`；`schema/enums.sql` 仅镜像给 sqlc 解析，不进 migrate）：
- `task_status`：`pending` / `processing` / `done` / `failed` / `dead`（原含 `retry_scheduled`，已随 scheduler 删除而弃用，枚举值保留为无害残留）
- `sync_status`：`pending` / `synced` / `failed`
- `rag_status`：`pending` / `done` / `failed`
- `outbox_status`：`pending` / `sent`

## 2. Kafka Topic（init-topics.sh 创建 7 个，partitions=3, rf=1）

`article.tasks` · `article.tasks.process` · `article.tasks.retry` · `article.tasks.dlq` · `article.sync` · `feishu.commands` · `feishu.commands.dlq`

> Go 的 `topics.go` 定义了其中 5 个常量：`article.tasks` / `article.tasks.retry` / `article.tasks.dlq` / `article.sync` / `feishu.commands`（缺 `article.tasks.process` 与 `feishu.commands.dlq`，由 Python 直接写魔法字符串，存在漂移风险）。

## 3. Producer / Consumer 归属

| Topic | Producer | Consumer | 作用 |
|---|---|---|---|
| `article.tasks` | Go `relay`（读 outbox 动态投递） | Porter `consumer.py`（组 `article-porters`） | 文章摄取指令入口（key=url_hash） |
| `article.tasks.process` | Porter；Retry（retry_at 到期时） | Worker `worker_process.py`（组 `article-workers`） | 真正干活的 topic（A→B→C→D→E→F 并发） |
| `article.tasks.retry` | Worker（失败）；Retry（未到期原样重投） | Retry `worker_retry.py`（组 `article-retry`） | 延迟重试缓冲（retry_at 时间戳法） |
| `article.tasks.dlq` | Worker（达上限 / 毒消息） | 无（人工 / AKHQ 查看） | 文章死信 |
| `article.sync` | Go `compensate` | 无（**预留，目前空转**） | 派生输出补偿事件 |
| `feishu.commands` | Go `commandProducer` | Router `feishu_router.py`（组 `feishu-router`） | 飞书命令（/ask 等） |
| `feishu.commands.dlq` | Router（失败） | 无（人工 / AKHQ） | 命令死信 |

Go 侧为纯生产者（仅启动期连通性 `ConsumeProbe`，非业务消费端）。relay / compensate / commandProducer / scheduler(已删) 都是 producer。

## 4. 各表谁用、做什么操作

### outbox（事务发件箱）
- Go `ingest`：收到飞书 URL 时，与 `tasks` **同事务** `INSERT` 一行（`status=pending`，`key=url_hash`，`topic=article.tasks`，`payload=meta JSON`）。先落库后发 Kafka，保证消息不丢。
- Go `relay`：周期扫 `status='pending'` → 按 `topic` 投递 Kafka → 成功后才 `MarkOutboxSent` 标 `sent`。
- 崩溃安全：若"投递成功但标 sent 前"崩溃，重启后仍是 `pending` → 重投；消费端靠 `url_hash` 幂等去重，重复投递无害。

### tasks（摄取队列 / 任务生命周期账本）
- Go `ingest`：与 `outbox` 同事务 `INSERT`。唯一索引 `url_hash` 去重——重复 URL 触发 `23505` 冲突 → 回滚且不写 outbox（不向 Kafka 重复投递）。初始 `status=pending`。
- Python `process.py`（经 `repo_tasks`）：用 Kafka `key(url_hash)` 反查拿 `task_id`（`get_task_by_url_hash`，因 `notes.task_id` 是 UNIQUE 外键）；处理开始 `set_task_status('processing')`；A/B/C 任一失败 `set_task_status('failed', error)`。
- Python `worker_process.py`：`_safe_inc_retry` → `increment_retry_count`(+1 并 commit，用于 `MAX_RETRIES` 上限)；达上限/不可重试 → `set_task_status('dead', error)`。
- Python `c_persist.py`：成功落库后 `set_task_status('done')`。

### notes（规范笔记，PG 权威源）
- Python `process.py` / `repo_notes.insert_note`：`INSERT`（`task_id` 唯一，`ON CONFLICT(task_id) DO NOTHING` 兜底幂等）。飞书 Wiki / Obsidian / Qdrant 都是它的派生副本。
- Python `process.py` 幂等跳过：`note_exists_for_task` 已存在时跳过 A/B，仅按 `sync_*_status` / `rag_status` 对未成功的派生输出补推（backfill）。
- Python D/E/F（经 `repo_notes`）：`update_sync` 回写 `feishu_url`/`obsidian_path` + `sync_feishu_status`/`sync_obsidian_status`；`set_rag_status` 回写 `rag_status`。各自独立短事务，失败只置 `failed`，不影响已落库笔记。
- Python `feishu_router.list_notes`：`SELECT ... ORDER BY created_at DESC` 供 `/notes` 命令展示。
- Go `compensate`：`ListSyncFailedNotes` 扫 `sync_*='failed'` → 发 `article.sync` → `ResetFailedSync` 翻回 `pending`。`article.sync` 目前无消费者，链路未闭环。

### chunks（RAG 切片）
- Python `f_rag` / `repo_notes.replace_chunks`：每篇笔记切片时**整篇重建**——先 `DELETE WHERE note_id=?`，再逐块 `INSERT`（`chunk_index`, `chunk_type`, `heading`, `content`, `qdrant_id`）。`qdrant_id` 唯一索引防并发重复行。
- 向量本身不在此表，由 `qdrant_id` 指向 Qdrant 里的 point。

### processed_commands（飞书命令幂等账本）
- Python `feishu_router`（启动）`ensure_processed_commands`：`CREATE TABLE IF NOT EXISTS`（防御性自愈合，即使迁移 `0005` 没落库也不在首条消息处崩溃）。
- Python `feishu_router`（消费时）`command_already_processed(message_id)`：每条 `feishu.commands` 消息先查本表。已处理过（成功/失败都算）→ 直接跳过，避免 `earliest` 重放 / 崩溃前未提交 offset 时向飞书群重复发答案或重复进 DLQ。
- Python `feishu_router`（处理后）`mark_command_processed`：`INSERT ... ON CONFLICT(message_id) DO UPDATE` 记录 `status`/`error`。`message_id` 即飞书消息 id、也是 Kafka key，是本表主键与去重依据。

## 5. 已知不一致 / 待清理（历史遗留）

1. `topics.go` 注释过时：`TopicArticleRetry` 描述为 Postgres 调度式，实际是 Kafka topic 路径。
2. `topics.go` 缺 `article.tasks.process` / `feishu.commands.dlq` 常量，存在魔法字符串漂移风险。
3. `article.sync` 有生产者(compensate)无消费者，补偿链路未闭环（可加消费者 + 同步重试上限 + DLQ）。
4. `retry_scheduled` 枚举值残留（因 PG 不支持直接 DROP 单个枚举值，保留为无害残留；如需彻底清理需重建类型迁移）。
