# kb-capture 表结构与 Kafka Topic 清单（inventory）

> 生成日期：2026-07-20。基于实读代码（非仅文档）。
> 最近一次清理：删除了未使用的 `retry_scheduled` 状态与 Go `scheduler.go`（重试实际走 Kafka `article.tasks.retry` topic）。
> Q3 闭环（2026-07-20）：新增 `worker_sync.py` 消费 `article.sync` 重推飞书/Obsidian，补 `notes.sync.dlq` topic 与 `sync_*_attempts` 列，达 5 次置 `dead`。补偿链路闭环。
> 2026-07-20 补：Go `topics.go` 补齐 `article.tasks.process` 常量（现 6 个齐全）；Python 新增 `common/topics.py` 统一常量，5 个 worker 改从它导入，魔法字符串已消除（topic 名三处——`topics.go` / `common/topics.py` / `init-topics.sh`——已加注释要求同步）。飞书重复文档问题记为 TODO（见 `docs/TODO.md`）。
> 2026-07-20 RAG 入口收敛：飞书命令路由（`feishu.commands` topic + `feishu_router.py` + `processed_commands` 表）已整体移除；**RAG 唯一提问入口改为「飞书群 @机器人」**，@机器人 判定在 Go `client.go` 的 `onMessageReceive` 中（本期仅打印 `[TODO]` 占位，处理逻辑后续实现）。HTTP `/ask`、CLI `rag_cli.py` 等其余入口同步删除。
> 2026-07-21 @机器人 RAG 已实现：新增 `rag_questions` 表（migration 0008，枚举改名 `rag_question_status`——因 `rag_status` 已被 notes 表占用，避免冲突）+ `feishu.rag` / `feishu.rag.results` 两个 topic。链路：Go `client.go` 命中 @机器人 → `StartRAG` 同事务写 `rag_questions`+`outbox(feishu.rag)` → relay 投递 → Python `worker_rag.py` 调 `ask()` 发 `feishu.rag.results` → Go 结果消费者 patch 飞书消息。设计定稿见 `docs/rag-at-bot-design.md`。

## 1. 数据库表（5 张 + 5 枚举）

| 表 | 用途 | 关键列 | 迁移 |
|---|---|---|---|
| `tasks` | 摄取队列 + 生命周期账本（本地消息表） | `url_hash`(唯一), `status`, `retry_count`, `payload jsonb`, `next_attempt_at` | `0001` |
| `notes` | 规范笔记（**PG 权威源**） | `task_id`(唯一FK→tasks), `markdown`, `tags[]`, `feishu_url`, `obsidian_path`, `sync_feishu_status`/`sync_obsidian_status`, `sync_feishu_attempts`/`sync_obsidian_attempts`(`0006`), `rag_status`, `updated_at`(`0002`) | `0001`+`0002`+`0006` |
| `chunks` | RAG 切片（向量在 Qdrant，本表存文本分块 + `qdrant_id` 引用） | `note_id`(FK cascade), `chunk_index`, `content`, `qdrant_id`(`0003` 由 `milvus_id` 改名), `chunk_type`/`heading`(`0004`) | `0001`+`0003`+`0004` |
| `outbox` | Transactional Outbox（与 tasks 同事务写，relay 投递） | `topic`, `key`(=url_hash), `payload jsonb`, `status`(pending/sent) | `0001` |
| `rag_questions` | @机器人 RAG 提问记录（关联键 `id`=rag_question_id UUID；`message_id` 永不出 Go） | `id`(UUID PK), `message_id`(TEXT, ''=未发思考中), `chat_id`, `question`, `answer`, `rag_status`(`rag_question_status`), `attempts`, `created_at`/`updated_at` | `0008` |

枚举（`0001` 用 `DO $$` 块创建，因 PG 不支持 `CREATE TYPE IF NOT EXISTS`；`schema/enums.sql` 仅镜像给 sqlc 解析，不进 migrate）：
- `task_status`：`pending` / `processing` / `done` / `failed` / `dead`（原含 `retry_scheduled`，已随 scheduler 删除而弃用，枚举值保留为无害残留）
- `sync_status`：`pending` / `success` / `failed` / `dead`（`dead` 由 `0006` 加入：同步重试达上限）
- `rag_status`：`pending` / `done` / `failed`（notes 表用，RAG 笔记状态）
- `rag_question_status`：`pending` / `done` / `failed`（`0008` 新增，@机器人 提问状态——因 `rag_status` 名已被 notes 占用而改名）
- `outbox_status`：`pending` / `sent`

## 2. Kafka Topic（init-topics.sh 创建 8 个，partitions=3, rf=1）

`article.tasks` · `article.tasks.process` · `article.tasks.retry` · `article.tasks.dlq` · `article.sync` · `notes.sync.dlq` · `feishu.rag` · `feishu.rag.results`

> Go 的 `topics.go` 已定义全部 8 个常量；Python 侧统一从 `common/topics.py` 导入，业务代码无魔法字符串。topic 名三处定义——`go/internal/kafka/topics.go` / `python/common/topics.py` / `deploy/kafka/init-topics.sh`——已加注释要求同步修改，防止漂移。

## 3. Producer / Consumer 归属

| Topic | Producer | Consumer | 作用 |
|---|---|---|---|
| `article.tasks` | Go `relay`（读 outbox 动态投递） | Porter `consumer.py`（组 `article-porters`） | 文章摄取指令入口（key=url_hash） |
| `article.tasks.process` | Porter；Retry（retry_at 到期时） | Worker `worker_process.py`（组 `article-workers`） | 真正干活的 topic（A→B→C→D→E→F 并发） |
| `article.tasks.retry` | Worker（失败）；Retry（未到期原样重投） | Retry `worker_retry.py`（组 `article-retry`） | 延迟重试缓冲（retry_at 时间戳法） |
| `article.tasks.dlq` | Worker（达上限 / 毒消息） | 无（人工 / AKHQ 查看） | 文章死信 |
| `article.sync` | Go `compensate` | Sync `worker_sync.py`（组 `article-sync`） | 派生输出补偿事件（重推飞书/Obsidian，闭环） |
| `notes.sync.dlq` | Sync `worker_sync.py`（同步达上限） | 无（人工 / AKHQ 查看） | 同步死信（飞书/Obsidian 重试耗尽） |
| `feishu.rag` | Go `relay`（读 `rag_questions`+`outbox` 同事务写后投递） | RAG `worker_rag.py`（组 `feishu-rag`） | @机器人 提问指令（key=rag_question_id UUID），触发 `ask()` |
| `feishu.rag.results` | RAG `worker_rag.py` | Go `rag_result_consumer`（组 `go-rag-result`） | RAG 结果回传（answer+citations / failed），Go 据此 patch 飞书消息 |

Go 侧为纯生产者（仅启动期连通性 `ConsumeProbe`，非业务消费端）。relay / compensate 都是 producer。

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
- Go `compensate`：`ListSyncFailedNotes` 扫 `sync_*='failed'` → 发 `article.sync`（payload=`SyncEvent{note_id,re_sync_feishu,re_sync_obsidian}`，key=note_id）→ `ResetFailedSync` 翻回 `pending`。
- Python `worker_sync.py`（Q3 新增，消费 `article.sync`，组 `article-sync`）：按 `SyncEvent` 调 `repo_notes.get_note_by_id` 取回笔记，复用 Stage D/E（`push_to_feishu` / `write_obsidian`）重推；成功回写 `sync_*_status='success'`，失败 `increment_sync_*_attempt` + 回写 `failed`。**补偿链路由此闭环**。
- 同步重试上限（防「总是失败」的 note 无限循环）：每次重推失败 `sync_*_attempts += 1`；达 5 次仍失败 → 置 `sync_*_status='dead'` 并 `publish` 到 `notes.sync.dlq`（该 topic 暂无消费者，人工 / AKHQ 查看）。`compensate` 只扫 `failed`，故 `dead` 不再被重投，循环终止。
- 提交语义对齐 `worker_retry`：逐条 `commit` offset（TopicPartition + OffsetAndMetadata），sleep 仅节流；意外错误（毒消息）进 `notes.sync.dlq` 并跳过，避免阻塞 topic。

### chunks（RAG 切片）
- Python `f_rag` / `repo_notes.replace_chunks`：每篇笔记切片时**整篇重建**——先 `DELETE WHERE note_id=?`，再逐块 `INSERT`（`chunk_index`, `chunk_type`, `heading`, `content`, `qdrant_id`）。`qdrant_id` 唯一索引防并发重复行。
- 向量本身不在此表，由 `qdrant_id` 指向 Qdrant 里的 point。

### rag_questions（@机器人 提问记录，RAG 问答链路）
- Go `client.go` `onMessageReceive`：命中 `isBotMentioned`（@机器人）后 `go c.StartRAG(...)`，异步编排。
- Go `rag_flow.StartRAG`：① 同事务 `INSERT rag_questions(id=UUID, message_id='', chat_id, question, rag_status='pending', attempts=0)` + `INSERT outbox(topic='feishu.rag', key=rag_question_id, payload)`；② 事务提交后 `SendThinking`（带 `Uuid=rag_question_id` 幂等）发"思考中"→ 拿 `message_id` 回填。复用现有 Outbox+relay"至少一次"投递。
- Python `worker_rag.py`（组 `feishu-rag`）：消费 `feishu.rag` → `ask(question, top_k=5)` → `publish(feishu.rag.results, {rag_question_id, answer, citations})`；失败重投 `feishu.rag`（payload 带 `attempts+1`），超 3 次发 `{status:'failed'}`。逐条 commit offset。
- Go `rag_result_consumer.RunResultConsumer`：消费 `feishu.rag.results` → 按 `rag_question_id` 查 `message_id` → 渲染文本（答案截断 2000 / 引用前 5 / 空结果兜底）→ `PatchText` patch 飞书消息 → `finishRAG` 写 `answer` + 翻 `done`/`failed`。patch 失败 3 次指数退避，仍失败记日志、仍置 done（答案在 DB）。
- Go `reconciler.RunReconciler`：周期扫 ① `message_id='' AND pending`（补发"思考中"并回填）② `pending AND created_at<now()-5min`（patch 超时提示并翻 done）。兜底双写崩溃 / 检索超时。
- **关键不变量**：`message_id`（飞书消息 id）永不出 Go，仅由 `rag_question_id`(UUID) 在 Kafka 往返中关联；Python 不持有飞书凭据，只跑 `ask()`。

## 5. 已知不一致 / 待清理（历史遗留）

1. ~~`topics.go` 注释过时：`TopicArticleRetry` 描述为 Postgres 调度式~~ → 已在 Q3 修正为「Kafka topic 路径」。
2. ~~`topics.go` 仍缺 `article.tasks.process` / `feishu.commands.dlq` 常量，存在魔法字符串漂移风险~~ → 2026-07-20 已修复（Go 补齐常量 + Python 新增 `common/topics.py` 统一导入 + `init-topics.sh` 加同步注释）。
3. ~~`article.sync` 有生产者无消费者，补偿链路未闭环~~ → Q3 已闭环（`worker_sync.py` 消费 + `notes.sync.dlq` + 同步重试上限）。
4. `retry_scheduled` 枚举值残留（因 PG 不支持直接 DROP 单个枚举值，保留为无害残留；如需彻底清理需重建类型迁移）。
5. `notes.sync.dlq` 暂无消费者（按设计暂留人工 / AKHQ 查看；如需自动处置可后续加消费者）。
6. 飞书命令路由（原 `feishu.commands` / `feishu_router.py` / `processed_commands` 表）已整体移除，RAG 入口收敛为「飞书群 @机器人」，并在 2026-07-21 实现完整链路（详见上方 `rag_questions` 与 `docs/rag-at-bot-design.md`）。
