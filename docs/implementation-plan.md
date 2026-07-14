# 知识库素材抓取助手 — 实施路线图（分步落地）

> 配套文档：[architecture.md](./architecture.md)（设计定稿，含 ER 图 / topic 流转图 / 时序图）。
> 本文档把设计拆成 **9 个 Phase、每个 Phase 含「目标 / 具体任务 / 关键文件 / 验证标准 / 完成定义」**，每 Phase 可独立验证后再进下一步。
> 里程碑：Phase 4 结束 = **Go 侧自闭环可演示**；Phase 8 结束 = **全链路闭环比 demo 更完整**。

---

## 总览与依赖顺序

```
Phase 0  仓库脚手架 + 基础设施容器(PG/Kafka/Milvus)   ← 一切基础
   │
Phase 1  Go: 连 PG + 连 Kafka                         ← 基础设施可通信
   │
Phase 2  Go: 飞书长连接 + 事件接收                     ← 能收到 URL
   │
Phase 3  Go: 校验 + URL 去重 + Outbox 双写             ← 事件→可靠落库
   │
Phase 4  Go: relay + 补偿扫描 + 重试调度              ← ★里程碑: Go 侧自闭环
   │
Phase 5  Python: 消费框架 + A/B/C(抓取/LLM/持久化)    ← 核心链路打通
   │
Phase 6  Python: D/E(推飞书 + 写 Obsidian)            ← 派生输出打通
   │
Phase 7  Python: F(RAG 切片+embedding+Milvus)         ← 知识库本体打通
   │
Phase 8  Python: 检索服务 + CLI + 飞书命令路由        ← ★里程碑: 全链路闭环
   │
Phase 9  端到端联调 + 幂等/重试/DLQ 可靠性演练         ← 交付前压测
```

---

## Phase 0 — 仓库脚手架 + 基础设施容器

**目标**：monorepo 目录成型，PG/Kafka(KRaft)/Milvus 一键起，schema 迁移可用。

**具体任务**
1. 建目录：`go/`、`python/worker/`、`python/api/`、`deploy/`、`deploy/migrations/`、`scripts/`、`docs/`（docs 已存在）。
2. 写 `deploy/docker-compose.yml`：
   - `postgres`（带 `pgcrypto` 以便 `uuid` 默认生成；可挂初始化脚本建库）
   - `kafka`（**KRaft 模式**，免 Zookeeper；建 4 个 topic：`article.tasks` / `article.tasks.retry` / `article.tasks.dlq` / `article.sync`，partition 数=1~3，key=url_hash）
   - `milvus-standalone`（etcd + minio + milvus 三容器或 standalone 一体）
3. 写 `deploy/.env.example` + 实际 `.env`（含 `POSTGRES_*`, `KAFKA_*`, `MILVUS_*`, `LARK_APP_ID/SECRET`, `GEMINI_API_KEY`, `OBSIDIAN_DIR`）；`.env` 进 `.gitignore`。
4. 写 `deploy/migrations/0001_init.sql`：建 `tasks` / `notes` / `chunks` / `outbox` 四表（结构见 architecture.md §2.2），含 `tasks.url_hash` 唯一索引、`notes.task_id` 唯一约束、各 `status` 枚举（用 `text` + CHECK 或 `enum` 类型）。
5. 选迁移方式：一次性 `psql` 初始化 job，或引入 `golang-migrate`（推荐，Go 侧可直接复用）。

**关键文件**：`docker-compose.yml`、`migrations/0001_init.sql`、`.env.example`、`go.mod`（空）、`python/` 占位。

**验证标准**
- `docker compose up -d` 后 `docker compose ps` 全 healthy。
- 进 PG 执行 `\dt` 看到 4 张表；`outbox` / `tasks` 可插入。
- `kafka` 侧用控制台 producer/consumer 能收发一条消息到 `article.tasks`。
- Milvus 端口（19530）可达。

**完成定义**：基础设施在本机一键起停，schema 已落库，不依赖任何手写 SQL 临时补表。

---

## Phase 1 — Go：连 PostgreSQL + 连 Kafka

**目标**：Go 进程能稳定连 PG（连接池）与 Kafka（生产者），为后续写库/发消息打底。

**具体任务**
1. `go mod init`，引入 `pgx/v5`（PG 驱动）、`segmentio/kafka-go`（Kafka 客户端，API 友好）、`joho/godotenv`（读 .env）。
2. `internal/config`：从环境变量加载所有配置（DB DSN、Kafka broker、topic 名）。
3. `internal/db`：用 `pgxpool` 建连接池，提供 `Ping()` 健康检查；封装事务 helper。
4. `internal/kafka`：建幂等生产者（`kafka.Writer`，`Balancer=Hash`（按 key 分区）），封装 `Publish(topic, key, payload)`。
5. `cmd/go-service/main.go`：启动后 Ping PG、发一条心跳测试消息到 `article.tasks`，打印成功即退出或常驻。

**关键文件**：`go/go.mod`、`go/internal/config`、`go/internal/db`、`go/internal/kafka`、`go/cmd/go-service/main.go`。

**验证标准**
- `go run ./cmd/go-service` 日志显示「PG connected」「Kafka published test msg」。
- 用 Kafka 控制台 consumer 能看到这条测试消息，`key` 字段存在。

**完成定义**：Go 对两个基础设施的连接有统一配置与可复用客户端，后续 Phase 只调封装好的方法。

---

## Phase 2 — Go：飞书长连接 + 事件接收

**目标**：真实接收飞书群消息事件，解析出 URL。

**具体任务**
1. 引入飞书 Go SDK（`github.com/larksuite/oapi-sdk-go/v3`）或基于 WS 自建长连接（推荐官方 SDK 的 `ws` client，等价你现在 Python 的 `lark.ws.Client`）。
2. `internal/feishu`：注册 `im.message.receive_v1` 事件回调；在回调里解析消息 JSON，正则提取首条 URL（`https?://...`），判断来源（微信 `/mp.weixin.qq.com`、X、`其他网页`）。
3. 暂不打飞书 API、不写库——只把「提取到的 URL + 原始事件 payload」打到日志，交给 Phase 3。
4. `main.go` 启动飞书 WS 长连接并阻塞。

**关键文件**：`go/internal/feishu`（事件处理）、`main.go` 接入。

**验证标准**
- 在飞书群发一条带链接的消息，`go-service` 日志打印出正确 URL 与来源判断。
- 发纯文本（无链接）时不报错、不打 URL。

**完成定义**：飞书事件端到端打通，URL 抽取逻辑可靠，进入下一 Phase 的入参已稳定。

---

## Phase 3 — Go：参数校验 + URL 去重 + Outbox 双写

**目标**：事件 → 可靠落库（tasks + outbox 同事务），且天然防双投。

**具体任务**
1. `internal/validate`：URL 合法性校验（http/https、可解析 host、黑名单过滤）、来源归一化。
2. `internal/repo`：
   - `FindTaskByURLHash(hash)`：查重。
   - `CreateTaskWithOutbox(tx, task, outbox)`：**同一 `pgx.Tx`** 内 `INSERT tasks` + `INSERT outbox`（topic=`article.tasks`, key=`url_hash`, payload=任务上下文）。
3. 在主流程：校验失败→丢弃并日志；查重命中→丢弃（幂等）；否则事务双写。
4. 并发安全：第二条同 URL 并发插入触发 `url_hash` 唯一冲突（`UniqueViolation`），捕获后当重复处理。

**关键文件**：`go/internal/validate`、`go/internal/repo`、`go/internal/feishu`（接 repo）。

**验证标准**
- 同一链接连发两次：PG 只多 1 行 `tasks`、1 行 `outbox(pending)`；Kafka 最终只收到 1 条（relay 在 Phase 4 推，此处先验证 outbox 仅 1 行）。
- 非法 URL（如 `ftp://` 或乱码）被拒，不落库。

**完成定义**：飞书事件已转化为「库里有、待投递」的可靠任务，双写与去重均验证通过。

---

## Phase 4 — Go：relay + 补偿扫描 + 重试调度 ★里程碑

**目标**：outbox 真正推到 Kafka；失败同步被重新触发；重试任务被重投。Go 侧至此自闭环。

**具体任务**
1. `internal/relay`：独立 goroutine，定时 `SELECT outbox WHERE status=pending ORDER BY created_at LIMIT n` → `kafka.Publish` → 成功 `UPDATE outbox SET status=sent, sent_at=now()`。崩溃重发靠 Kafka 幂等 + 消费端 `url_hash` 去重。
2. `internal/compensate`：定时扫 `notes WHERE sync_feishu_status='failed' OR sync_obsidian_status='failed'` → 对每行发 `article.sync`（key=`url_hash`，payload 含 note_id）→ Python 在 Phase 6 消费重推。
3. `internal/scheduler`：定时扫 `tasks WHERE status='retry_scheduled' AND next_attempt_at<=now()` → 重投 `article.tasks`（更新 `status` 回 `pending`/重发 outbox）。
4. `main.go` 启动飞书 WS + relay + compensate + scheduler 四个常驻组件。

**关键文件**：`go/internal/relay`、`go/internal/compensate`、`go/internal/scheduler`。

**验证标准**
- 手动插 1 行 `outbox(pending)` → 日志显示已发 Kafka 且 `status=sent`。
- 手动插 1 行 `notes(failed sync)` → `article.sync` 出现对应消息。
- 手动插 1 行 `tasks(retry_scheduled, next_attempt_at=过去)` → 被重投 `article.tasks`。

**完成定义**：**★ Go 侧里程碑达成**——接收、去重、可靠投递、失败补偿、重试调度全部就位，可独立演示「飞书发链接 → Kafka 收到任务 / 补偿事件」。

---

## Phase 5 — Python：消费框架 + A/B/C（抓取 / LLM / 持久化）

**目标**：Python 从 Kafka 消费，跑通核心链路 A→B→C，notes 落库。

**具体任务**
1. `python/` 建 venv，装 `kafka-python`（或 `confluent-kafka`）、`sqlalchemy`、`psycopg`、`google-genai`、`httpx`、`beautifulsoup4`、`readability-lxml`。
2. `python/common/db.py`：SQLAlchemy engine + session；`repo_tasks.py` / `repo_notes.py`（状态查询与更新）。
3. `python/worker/consumer.py`：**消费组 `article-workers`**，循环 `poll`；处理逻辑包在「先落库、后 commit offset」中（用 `enable_auto_commit=False`，手动 `commit` 在 `task.status=done` 之后）。
4. 移植 `main.py`：
   - `stage_a_fetch` ← `fetch_and_clean_article` / `_extract_content` / `_looks_like_junk`（微信特判保留）。
   - `stage_b_generate` ← `generate_obsidian_note`（Gemini 产笔记 + Q&A，正文截断规则保留）。
   - `stage_c_persist`：幂等写 `notes`（`task_id` 唯一约束；已存在则跳过 A/B）。
5. 流水线入口 `process(task)`：查状态→跳过已完成→跑 A/B/C→置 `notes` 行。

**关键文件**：`python/common/*`、`python/worker/consumer.py`、`python/worker/stages/a_fetch.py`、`b_generate.py`、`c_persist.py`。

**验证标准**
- 往 `article.tasks` 发一条真实文章 URL → worker 日志跑完 A/B/C → PG `notes` 出现 `markdown`、`qa_jsonb`、`tags`。
- 同消息重投（模拟崩溃重发）→ 因 `notes` 已存在，跳过 A/B，不重复调 Gemini、不重复建行。

**完成定义**：核心链路打通，笔记可靠落库，消费端幂等验证通过。

---

## Phase 6 — Python：D/E（推飞书 + 写 Obsidian）

**目标**：派生输出打通，同步状态机生效。

**具体任务**
1. `python/worker/stages/d_feishu.py`：移植 `_strip_frontmatter` / `_convert_markdown_to_blocks` / `_create_wiki_doc` / `_insert_descendants`（`obj_token` vs `node_token` 坑照旧处理；表格清 `merge_info`）。完成后写 `notes.feishu_url` + `sync_feishu_status='success'`；失败置 `'failed'`。
2. `python/worker/stages/e_obsidian.py`：移植 `save_to_obsidian`（清非法文件名字符），写 `notes.obsidian_path` + `sync_obsidian_status`。
3. `article.sync` 消费：收到补偿事件→读 PG `markdown`→重跑 D/E（不重跑 A/B/C/F）。
4. D/E 失败不阻塞 `task.status=done`（核心链路 A→B→C→F 已达成才 done）。

**关键文件**：`python/worker/stages/d_feishu.py`、`e_obsidian.py`、`python/worker/sync_consumer.py`。

**验证标准**
- 一篇笔记处理后：飞书知识库出现对应文档；本地 Obsidian 目录出现 `.md`。
- 手动把某 `notes.sync_feishu_status` 改成 `failed` → Go 补偿发 `article.sync` → Python 重推成功 → 状态回 `success`。
- 飞书写入故意报错 → 状态 `failed`，但 `task.status` 仍为 `done`（不拖垮主生命周期）。

**完成定义**：飞书 + Obsidian 双输出打通，异步补偿闭环可演示。

---

## Phase 7 — Python：F（RAG 切片 + embedding + Milvus）

**目标**：知识库本体成型，笔记可被语义检索。

**具体任务**
1. `python/common/milvus.py`：连 Milvus，建 `note_chunks` collection（`chunk_id` PK / `note_id` / `content` / `embedding`(768) / `tags`，metric=COSINE，索引 HNSW）。
2. `python/worker/stages/f_rag.py`：
   - **切片**：结构感知（按 `##` 标题切），超长章节窗口兜底（~600 token / overlap 80）；`qa_jsonb` 逐条拆 chunk。
   - **embedding**：调 `gemini-embedding-001`，维度截到 **768**，**手动 L2 归一化**（Google 要求非 3072 须归一化）。
   - **写库**：Milvus `insert` 拿 `entity id` → 落 PG `chunks`（`note_id`, `chunk_index`, `content`, `milvus_id`）。
3. 完成后 `notes.rag_status='success'`；失败 `'failed'`（核心链路未达成 → 不置 done，进重试）。

**关键文件**：`python/worker/stages/f_rag.py`、`python/common/milvus.py`、`python/common/embed.py`。

**验证标准**
- 一篇笔记处理后：Milvus `note_chunks` 有该 `note_id` 的向量；PG `chunks` 有对应行；`rag_status='success'`。
- `task.status='done'` 仅在 A/B/C/F 全成功后置（D/E 失败不影响）。
- `rag_status='failed'` 时任务进入 `article.tasks.retry` 重试。

**完成定义**：RAG 入库闭环，笔记进入可检索状态。

---

## Phase 8 — Python：检索服务 + CLI + 飞书命令路由 ★里程碑

**目标**：检索侧闭环，全链路可演示。

**具体任务**
1. `python/api/main.py`：FastAPI
   - `GET /search?q=`：同模型 embedding query → Milvus top-k → 返回 chunk + 笔记元数据（title/url/feishu_url/所属 Q&A）。
   - `POST /ask`：检索 + 调 Gemini 合成答案（给飞书 bot 用）。
   - 服务读 PG 取笔记元数据、连 Milvus 检索。
2. `scripts/query.py`：CLI 封装 `/search`，本地 / Claude Code 用。
3. Go 飞书命令路由：识别群消息「@bot 检索 <问题>」→ HTTP `POST /ask` → 把答案回群（同步请求/响应）。

**关键文件**：`python/api/main.py`、`scripts/query.py`、`go/internal/feishu`（命令分支）。

**验证标准**
- `python scripts/query.py "一致性哈希怎么答"` → 返回相关 chunk + 笔记链接。
- 飞书群发「@bot 检索 一致性哈希」→ 群内收到 Gemini 合成的可念答案。

**完成定义**：**★ 全链路里程碑达成**——发链接→入库→可检索→移动端可问，端到端打通。

---

## Phase 9 — 端到端联调 + 可靠性演练

**目标**：交付前把可靠性设计真正跑一遍，确保「不丢、不重、可恢复」。

**具体任务**
1. **重投幂等**：同 URL 连发 3 次 / 手动重投 Kafka → 验证只 1 篇笔记、1 套飞书文档、1 组向量。
2. **抓取失败重试**：mock 网页 5xx → 任务进 `retry_scheduled` → 调度器重投 → 成功；耗尽→`article.tasks.dlq` + `status=dead`。
3. **飞书写入失败补偿**：临时改错 token → D 失败 → `sync_feishu_status='failed'` → Go 补偿 → 修复后重推成功。
4. **RAG 失败重试**：Milvus 临时不可达 → `rag_status='failed'` → 重试至成功或 dead。
5. **全链路压一封板**：连续发 10+ 不同链接，观察无堆积、无重复、状态机正确。

**关键文件**：无新增，主要是联调脚本 / 手动演练 checklist（可补 `docs/test-checklist.md`）。

**完成定义**：可靠性三要素（不丢 / 不重 / 可恢复）均经演练验证，项目可交付。

---

## 建议的提交节奏（git）

每 Phase 一个 feature 分支 + 一个 PR，便于复盘与面试展示「演进过程」：
- `phase0-scaffold` → `phase1-go-clients` → ... → `phase9-resilience`
- 每 PR 写明「目标 / 验证 / 与设计文档哪节对应」，让仓库本身就是一份成长记录。

---

_路线图版本：v1.0。与 architecture.md 配套；任何实现改动需回写对应文档。_
