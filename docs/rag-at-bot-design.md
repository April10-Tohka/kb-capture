# @机器人 RAG 问答 — 设计定稿

> 状态：已定稿，进入实现（Craft）
> 设计方式：grill-me 逐分支对齐（分支 1 架构 → 2 飞书收发归属 → 3 消息形态 → 5 渲染 → 4 数据模型 → 6 异常边界）

## 1. 架构选型（A + A2）

- **方案 A — Kafka 往返 + Go 管飞书 I/O**：Go 负责"发思考中"和"patch 结果"，Python 只跑 `ask()`。
- **A2 — 内部 `rag_question_id`（UUID）做关联键，`message_id` 永不出 Go**。
- 复用现有 **Outbox + relay** 机制做"至少一次"投递（ingest 同事务写业务表 + outbox，relay 后台 goroutine 扫 pending 投递 Kafka，消费端按 key 去重）。`feishu.rag` 直接套该模式，零新机制。
- 职责边界与现有架构一致：Go = 飞书门面 + 基础设施；Python = AI/RAG。

### 为什么不是其他方案
- **B（Kafka 单向·Python 编辑）**：持久化，但飞书编辑权落在 Python。
- **C（gRPC 同步）**：代码最短、无 Kafka，但无"至少一次"保证，任一方崩溃可能丢答案。
- **D（Go 轮询 DB）**：持久化，但需 `displayed` 标记防重复编辑、有轮询开销与延迟。A 方案一次 patch 天然规避。

## 2. 链路时序

1. 飞书群 @机器人 → Go `onMessageReceive` 命中 `isBotMentioned` 为真。
2. Go 清洗问题文本（去除 `@_user_1` 占位符）。
3. **同事务** `INSERT rag_questions(id=uuid, message_id=NULL, chat_id, question, rag_status='pending', attempts=0)` + `INSERT outbox(topic='feishu.rag', payload={rag_question_id, question, chat_id})`。
4. relay goroutine 扫 pending outbox → `PublishToTopic('feishu.rag', ...)` → 标 sent。
5. Go 调飞书 `CreateMessage`（带 `Uuid` 幂等）发"思考中…请稍等！" → 拿到 `message_id` → `UPDATE rag_questions SET message_id=? WHERE id=?`。
   - 若崩溃在 3–5 之间：reconciler 扫 `message_id IS NULL AND status='pending'` 补发并回填。
6. Python `worker_rag` 消费 `feishu.rag` → `ask(question, top_k=5)`：
   - 成功 → 组装 `{rag_question_id, answer, citations}` → 发 `feishu.rag.results` → commit offset。
   - 失败 → 不 commit / 重投 `feishu.rag`（payload 带 `attempts+1`）；超 **3** 次 → 发 `feishu.rag.results{rag_question_id, status:'failed'}`。
7. Go 消费 `feishu.rag.results`：
   - 成功 → 按 `rag_question_id` 查 `message_id` → 渲染文本（答案 + 引用）→ `PatchMessage` → `UPDATE rag_questions SET answer=?, rag_status='done'`。
   - failed → patch `抱歉，知识库检索暂时失败，请稍后再试` → `rag_status='failed'`。
   - patch 失败 → **3 次指数退避**重试；仍失败记 error 日志、`rag_status` 仍置 `done`（答案已在 DB，只是没贴回群），不阻塞。
8. reconciler 同时扫 `status='pending' AND created_at < now()-5min` → patch `检索耗时较长，请稍候或换问法`。

## 3. 数据模型（migration 0008）

> ⚠️ 实现偏差：`rag_status` 枚举名已被 notes 表(0001_init)占用，实际建表改用 `rag_question_status`，列类型相应为 `rag_question_status`。其余字段与下一致。

```sql
CREATE TYPE rag_question_status AS ENUM ('pending', 'done', 'failed');

CREATE TABLE rag_questions (
  id          UUID PRIMARY KEY,          -- rag_question_id（内部关联键，Python 只见到它）
  message_id  TEXT NOT NULL,             -- 飞书消息 id，Go 私有，永不出 Go
  chat_id     TEXT NOT NULL,             -- 提问所在群
  question    TEXT NOT NULL,             -- @机器人 时清洗后的问题文本
  answer      TEXT,                      -- Go 收到结果后回填（审计/重放用）
  rag_status  rag_status NOT NULL DEFAULT 'pending',
  attempts    INT NOT NULL DEFAULT 0,    -- RAG 生成重试计数，上限 3
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_rag_questions_status ON rag_questions(rag_status);
```

要点：
- `rag_status` 用 enum（`pending`/`done`/`failed`）。
- `answer` 允许 NULL（pending 时还没结果）。
- **无 `displayed` 列**——A 方案一次 patch，不需要。
- `attempts` 服务于分支 6(b) 的重试上限。

## 4. Topic 设计（新增 2 个）

| topic | 方向 | payload | 消费者 |
|---|---|---|---|
| `feishu.rag` | Go →(outbox/relay)→ Python | `{rag_question_id, question, chat_id}` | `worker_rag` |
| `feishu.rag.results` | Python → Go | `{rag_question_id, answer?, citations?, status?}` | Go result_consumer |

- 在 `go/internal/kafka/topics.go` 与 `python/common/topics.py` 各加 2 个常量。
- `deploy/kafka/init-topics.sh` 的 TOPICS 加这 2 个（现 6 → 8 个）。

## 5. Go 侧改动文件

- `go/internal/feishu/msg.go`（**新**）：飞书发/编辑封装
  - `SendThinking(chat_id string, idempotencyUUID string) (messageID string, err error)`：用 lark `Message.Create`（带 `Uuid(idempotencyUUID)` builder）发文本 `正在检索知识库思考中...请稍等！`，返回 `message_id`。
  - `PatchText(messageID string, text string) error`：用 lark `Message.Patch`/`Update` 整体替换文本消息 content。
- `go/internal/feishu/client.go`：@机器人 分支从 `[TODO]` 改为调 `ragflow.StartRAG(ctx, chat_id, question)`（先清洗文本）。
- `go/internal/feishu/rag_flow.go`（**新**）：编排
  - `StartRAG(ctx, chat_id, question)`：开事务写 `rag_questions` + `outbox`；commit 后 `SendThinking` 拿 `message_id` 回填；返回。
- `go/internal/feishu/rag_result_consumer.go`（**新**）：消费 `feishu.rag.results`
  - `Run(ctx)` goroutine：kafka consumer → 按 `rag_question_id` 查 `message_id` → 渲染 → `PatchText` → 更新 `rag_status`；patch 失败 3 次退避。
- `go/internal/feishu/reconciler.go`（**新**）：后台 goroutine
  - 周期扫 `message_id IS NULL AND pending`（补发思考中并回填）；扫 `pending AND created_at<now()-5min`（patch 超时提示）。
- `go/cmd/go-service/main.go`：拉起 `resultConsumer.Run(ctx)` 与 `reconciler.Run(ctx)` 两个后台 goroutine（沿用 `go relaySvc.Run(ctx)` 先例）。

## 6. Python 侧改动文件

- `python/common/topics.py`：加 `TOPIC_FEISHU_RAG = "feishu.rag"` / `TOPIC_FEISHU_RAG_RESULTS = "feishu.rag.results"`。
- `python/worker/worker_rag.py`（**新**，照 `worker_sync.py` 模板）：
  - 连接 Kafka 消费 `feishu.rag`；逐条 commit offset。
  - 调 `rag/retrieve.ask(question, top_k=5)` 得 `{answer, citations}`。
  - 成功 → `producer.produce(TOPIC_FEISHU_RAG_RESULTS, {rag_question_id, answer, citations})`。
  - 失败/异常 → 不 commit 或重投 `feishu.rag`（payload `attempts+1`）；超 3 次 → 发 `{rag_question_id, status:'failed'}`。
- `scripts/start_python.sh`：加第 5 进程 `worker_rag.py`（前缀 `RAG`）。

## 7. 渲染规则（文本消息）

- 答案正文超过 **2000 字** → 截断到 2000 并追加 `…（内容已截断，完整版见知识库）`。
- 引用取前 **5** 条，编号文本行：
  ```
  参考来源：
  [1] 《Go Kafka Outbox 模式》 https://...
  [2] 《...》 https://...
  ```
  （title 加书名号、url 原样，纯文本可点击）
- 空结果（`ask()` 返回空 answer / 无线索）→ `未能在知识库中找到相关答案，换个问法试试？`，不列引用。
- 飞书 `text` 消息 `content.text` 上限约 3000 字符，上述规则保证总内容稳定 < 3000，patch 不会超限。

## 8. 异常边界（已对齐）

| 场景 | 处理 |
|---|---|
| 双写崩溃（发思考中 vs 写库之间） | 先事务写 `rag_questions(pending, message_id=NULL)` + outbox，再发思考中回填；reconciler 补发 NULL message_id 的 pending |
| RAG 生成失败 | Python 重投 `feishu.rag`（attempts+1），超 3 次发 `status:'failed'`；Go patch 失败兜底文案 |
| patch 编辑失败 | Go 3 次指数退避；仍失败记日志、`rag_status` 仍置 done |
| RAG 超时 | reconciler 扫 `pending AND created_at<now()-5min` → patch 超时提示；先不加熔断 |

## 9. 验证（WSL 手动）

```bash
cd ~/kb-capture
migrate -path deploy/migrations -database "$PG_URL" up   # 应用 0008
go build ./...                                           # 确认 Go 改动编译通过
# 重启 go-service 与 scripts/start_python.sh（已含 RAG 进程）
# 飞书群 @机器人 "什么是 Outbox" → 先见"思考中…请稍等！" → 几秒后变答案 + 引用
```

## 10. 实现顺序

1. migration 0008（表 + enum）
2. topic 常量（Go + Python）
3. Go：msg.go（发/编辑封装）
4. Go：rag_flow.go（事务编排）
5. Go：rag_result_consumer.go
6. Go：reconciler.go
7. Go：client.go 接线 + main.go 拉起 goroutine
8. Python：worker_rag.py + topics.py
9. scripts/start_python.sh 加 RAG 进程
10. 语法校验 + docs/inventory.md 更新
