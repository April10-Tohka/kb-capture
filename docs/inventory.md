# kb-capture 表结构与 Kafka Topic 清单（inventory）

> 生成日期：2026-07-20。基于实读代码（非仅文档）。
> 最近一次清理：删除了未使用的 `retry_scheduled` 状态与 Go `scheduler.go`（重试实际走 Kafka `article.tasks.retry` topic）。
> Q3 闭环（2026-07-20）：新增 `worker_sync.py` 消费 `article.sync` 重推飞书/Obsidian，补 `notes.sync.dlq` topic 与 `sync_*_attempts` 列，达 5 次置 `dead`。补偿链路闭环。
> 2026-07-20 补：Go `topics.go` 补齐 `article.tasks.process` / `feishu.commands.dlq` 常量（现 8 个齐全）；Python 新增 `common/topics.py` 统一常量，5 个 worker 改从它导入，魔法字符串已消除（topic 名三处——`topics.go` / `common/topics.py` / `init-topics.sh`——已加注释要求同步）。飞书重复文档问题记为 TODO（见 `docs/TODO.md`）。

## 1. 数据库表（5 张 + 4 枚举）

| 表 | 用途 | 关键列 | 迁移 |
|---|---|---|---|
| `tasks` | 摄取队列 + 生命周期账本（本地消息表） | `url_hash`(唯一), `status`, `retry_count`, `payload jsonb`, `next_attempt_at` | `0001` |
| `notes` | 规范笔记（**PG 权威源**） | `task_id`(唯一FK→tasks), `markdown`, `tags[]`, `feishu_url`, `obsidian_path`, `sync_feishu_status`/`sync_obsidian_status`, `sync_feishu_attempts`/`sync_obsidian_attempts`(`0006`), `rag_status`, `updated_at`(`0002`) | `0001`+`0002`+`0006` |
| `chunks` | RAG 切片（向量在 Qdrant，本表存文本分块 + `qdrant_id` 引用） | `note_id`(FK cascade), `chunk_index`, `content`, `qdrant_id`(`0003` 由 `milvus_id` 改名), `chunk_type`/`heading`(`0004`) | `0001`+`0003`+`0004` |
| `outbox` | Transactional Outbox（与 tasks 同事务写，relay 投递） | `topic`, `key`(=url_hash), `payload jsonb`, `status`(pending/sent) | `0001` |
| `processed_commands` | 飞书命令幂等去重账本 | `message_id`(PK), `chat_id`, `command`, `args`, `status`, `error`, `replied_at` | `0005_processed_commands` |

枚举（`0001` 用 `DO $$` 块创建，因 PG 不支持 `CREATE TYPE IF NOT EXISTS`；`schema/enums.sql` 仅镜像给 sqlc 解析，不进 migrate）：
- `task_status`：`pending` / `processing` / `done` / `failed` / `dead`（原含 `retry_scheduled`，已随 scheduler 删除而弃用，枚举值保留为无害残留）
- `sync_status`：`pending` / `success` / `failed` / `dead`（`dead` 由 `0006` 加入：同步重试达上限）
- `rag_status`：`pending` / `done` / `failed`
- `outbox_status`：`pending` / `sent`

## 2. Kafka Topic（init-topics.sh 创建 8 个，partitions=3, rf=1）

`article.tasks` · `article.tasks.process` · `article.tasks.retry` · `article.tasks.dlq` · `article.sync` · `notes.sync.dlq` · `feishu.commands` · `feishu.commands.dlq`

> Go 的 `topics.go` 已定义全部 8 个常量（2026-07-20 补齐 `article.tasks.process` 与 `feishu.commands.dlq`）；Python 侧统一从 `common/topics.py` 导入，业务代码无魔法字符串。topic 名三处定义——`go/internal/kafka/topics.go` / `python/common/topics.py` / `deploy/kafka/init-topics.sh`——已加注释要求同步修改，防止漂移。

## 3. Producer / Consumer 归属

| Topic | Producer | Consumer | 作用 |
|---|---|---|---|
| `article.tasks` | Go `relay`（读 outbox 动态投递） | Porter `consumer.py`（组 `article-porters`） | 文章摄取指令入口（key=url_hash） |
| `article.tasks.process` | Porter；Retry（retry_at 到期时） | Worker `worker_process.py`（组 `article-workers`） | 真正干活的 topic（A→B→C→D→E→F 并发） |
| `article.tasks.retry` | Worker（失败）；Retry（未到期原样重投） | Retry `worker_retry.py`（组 `article-retry`） | 延迟重试缓冲（retry_at 时间戳法） |
| `article.tasks.dlq` | Worker（达上限 / 毒消息） | 无（人工 / AKHQ 查看） | 文章死信 |
| `article.sync` | Go `compensate` | Sync `worker_sync.py`（组 `article-sync`） | 派生输出补偿事件（重推飞书/Obsidian，闭环） |
| `notes.sync.dlq` | Sync `worker_sync.py`（同步达上限） | 无（人工 / AKHQ 查看） | 同步死信（飞书/Obsidian 重试耗尽） |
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
- Go `compensate`：`ListSyncFailedNotes` 扫 `sync_*='failed'` → 发 `article.sync`（payload=`SyncEvent{note_id,re_sync_feishu,re_sync_obsidian}`，key=note_id）→ `ResetFailedSync` 翻回 `pending`。
- Python `worker_sync.py`（Q3 新增，消费 `article.sync`，组 `article-sync`）：按 `SyncEvent` 调 `repo_notes.get_note_by_id` 取回笔记，复用 Stage D/E（`push_to_feishu` / `write_obsidian`）重推；成功回写 `sync_*_status='success'`，失败 `increment_sync_*_attempt` + 回写 `failed`。**补偿链路由此闭环**。
- 同步重试上限（防「总是失败」的 note 无限循环）：每次重推失败 `sync_*_attempts += 1`；达 5 次仍失败 → 置 `sync_*_status='dead'` 并 `publish` 到 `notes.sync.dlq`（该 topic 暂无消费者，人工 / AKHQ 查看）。`compensate` 只扫 `failed`，故 `dead` 不再被重投，循环终止。
- 提交语义对齐 `worker_retry`：逐条 `commit` offset（TopicPartition + OffsetAndMetadata），sleep 仅节流；意外错误（毒消息）进 `notes.sync.dlq` 并跳过，避免阻塞 topic。

### chunks（RAG 切片）
- Python `f_rag` / `repo_notes.replace_chunks`：每篇笔记切片时**整篇重建**——先 `DELETE WHERE note_id=?`，再逐块 `INSERT`（`chunk_index`, `chunk_type`, `heading`, `content`, `qdrant_id`）。`qdrant_id` 唯一索引防并发重复行。
- 向量本身不在此表，由 `qdrant_id` 指向 Qdrant 里的 point。

### processed_commands（飞书命令幂等账本）
- Python `feishu_router`（启动）`ensure_processed_commands`：`CREATE TABLE IF NOT EXISTS`（防御性自愈合，即使迁移 `0005` 没落库也不在首条消息处崩溃）。
- Python `feishu_router`（消费时）`command_already_processed(message_id)`：每条 `feishu.commands` 消息先查本表。已处理过（成功/失败都算）→ 直接跳过，避免 `earliest` 重放 / 崩溃前未提交 offset 时向飞书群重复发答案或重复进 DLQ。
- Python `feishu_router`（处理后）`mark_command_processed`：`INSERT ... ON CONFLICT(message_id) DO UPDATE` 记录 `status`/`error`。`message_id` 即飞书消息 id、也是 Kafka key，是本表主键与去重依据。

## 5. 已知不一致 / 待清理（历史遗留）

1. ~~`topics.go` 注释过时：`TopicArticleRetry` 描述为 Postgres 调度式~~ → 已在 Q3 修正为「Kafka topic 路径」。
2. ~~`topics.go` 仍缺 `article.tasks.process` / `feishu.commands.dlq` 常量，存在魔法字符串漂移风险~~ → 2026-07-20 已修复（Go 补齐常量 + Python 新增 `common/topics.py` 统一导入 + `init-topics.sh` 加同步注释）。
3. ~~`article.sync` 有生产者无消费者，补偿链路未闭环~~ → Q3 已闭环（`worker_sync.py` 消费 + `notes.sync.dlq` + 同步重试上限）。
4. `retry_scheduled` 枚举值残留（因 PG 不支持直接 DROP 单个枚举值，保留为无害残留；如需彻底清理需重建类型迁移）。
5. `notes.sync.dlq` 暂无消费者（按设计暂留人工 / AKHQ 查看；如需自动处置可后续加消费者）。
