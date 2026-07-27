# 飞书群驱动个人知识库：Go 网关 + RAG 离线管道 · 完整技术方案与代码交付方案

> 本文档承接 `rag_offline_pipeline_qdrant.md`（RAG 离线阶段，Python 侧，已定稿，不改动其内部设计），
> 新增并统一定义：**Go 侧（飞书接入 + Outbox/Relay）** 的技术方案、**Go ↔ Python 的 Kafka 契约**、
> 以及**可直接派发给 Coding Agent 的分阶段代码交付计划**。

---

## 0. Monorepo 总体目录结构

两个语言栈解耦但同仓管理，便于本地一键起环境、共享 Kafka Topic 契约文档。

```
personal-kb/
├── feishu-gateway/          # Go：飞书接入 + outbox/relay（本文档新增部分）
│   └── ...（见第 2 节）
├── rag_pipeline/            # Python：RAG 离线阶段（rag_offline_pipeline_qdrant.md 已定稿，不重复展开）
│   └── ...
├── contracts/               # Go/Python 共享的 Kafka 消息契约（唯一真相源）
│   └── kafka_topics.md      # 见第 1 节，双方 PR 修改 topic schema 时必须同步这里
├── docker-compose.yml       # 统一起 Postgres(Go库+Python库两个schema) + Kafka(KRaft) + Qdrant
└── README.md
```

**关键原则：Go 和 Python 除了 Kafka 之外没有任何直接耦合**——不共享数据库表、不共享代码包。
即使二者用同一个 PostgreSQL 实例（本地开发省资源），也要用不同的 schema（`gateway` / `rag`）隔离，
避免"表级耦合"把 Kafka 解耦的意义架空。

---

## 1. Go ↔ Python 集成契约（在 `rag.url.ingest` 基础上补充）

RAG 文档里 `rag.url.ingest` 的 value 定义是 `{url, priority, enqueue_time}`，这是 Python 侧真正消费的字段，
**保持不变**。Go 侧作为生产者，建议在消息体里多带一层 `source` 溯源信息，Python 侧可以完全忽略，
但对未来排查"这个 URL 是谁在什么时间从哪个群丢进来的"非常有价值：

```jsonc
// topic: rag.url.ingest, key = 归一化后的 url
{
  "url": "https://example.com/post/123",
  "priority": 5, // 默认 5，预留字段，暂不做差异化调度
  "enqueue_time": "2026-07-27T10:00:00Z",
  "source": {
    // Python 侧可忽略，仅用于溯源，不做为妥协引入强耦合
    "channel": "feishu",
    "chat_id": "oc_xxx",
    "message_id": "om_xxx",
    "sender_open_id": "ou_xxx",
  },
}
```

Go 侧发送时**必须保证 `url` 字段就是 Python 侧要的最终 URL**（即 Go 已完成归一化/去重职责边界），
Python 拿到后不再做二次归一化判断，只做内容级去重（hash 比对，RAG 文档已覆盖）。

---

## 2. Go 侧详细设计（`feishu-gateway`）

### 2.1 目录结构

```
feishu-gateway/
├── cmd/
│   └── gateway/
│       └── main.go            # 单二进制，内部起两个 goroutine：ws-listener + relay
├── internal/
│   ├── config/
│   │   └── config.go          # 环境变量：FEISHU_APP_ID/SECRET, PG_DSN, KAFKA_BOOTSTRAP, DEDUP_COOLDOWN 等
│   ├── feishu/
│   │   ├── client.go          # oapi-sdk-go WS 长连接客户端封装
│   │   └── handler.go         # im.message.receive_v1 事件处理，转成内部 IncomingMessage
│   ├── urlx/
│   │   ├── extract.go         # 从消息内容(text富文本)中提取所有 URL
│   │   └── normalize.go       # URL 归一化规则（见 2.4）
│   ├── dedup/
│   │   └── repository.go      # 查询/写入 url_seen 表，判断是否需要入队
│   ├── outbox/
│   │   ├── model.go           # OutboxEvent 结构体
│   │   └── repository.go      # 写 outbox（与 dedup 判断在同一事务内）
│   ├── relay/
│   │   └── relay.go           # 轮询 outbox -> produce kafka -> 标记 sent
│   └── kafkaio/
│       └── producer.go        # 幂等 producer 封装（acks=all, enable.idempotence=true）
├── migrations/
│   ├── 0001_init.sql           # 见 2.3 建表语句
├── go.mod
└── Dockerfile
```

### 2.2 飞书接入

- SDK：`github.com/larksuite/oapi-sdk-go/v3`，使用其长连接（WebSocket）事件客户端，无需公网回调地址，适合个人项目部署在内网/家里。
- 订阅事件：`im.message.receive_v1`（群消息接收）。
- 飞书消息体存在多种 `msg_type`（`text` / `post` 富文本 / `share_chat` / 卡片等），**第一期只处理 `text`**，
  其余类型记录日志但不报错（避免 SDK 回调 panic 影响长连接）。
- 事件处理函数职责单一：反序列化消息 → 抽取纯文本内容 → 交给 `urlx.Extract`，本身不做任何数据库/Kafka 操作，
  便于单元测试（mock 掉下游依赖）。

### 2.3 PostgreSQL 表设计（`gateway` schema）

```sql
-- 去重判定表：记录一个"归一化后的URL"最近一次被成功入队的时间
CREATE TABLE gateway.url_seen (
    url                 TEXT PRIMARY KEY,
    first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_enqueued_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    seen_count          INT NOT NULL DEFAULT 1
);

-- Outbox 表：Go 侧本地事务写入，relay 后台轮询投递
CREATE TABLE gateway.outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    topic           TEXT NOT NULL,           -- 目前固定 'rag.url.ingest'
    message_key     TEXT NOT NULL,           -- 归一化 url，作为 kafka key
    payload         JSONB NOT NULL,          -- 第1节定义的完整 value
    status          TEXT NOT NULL DEFAULT 'pending',  -- pending / sent / failed
    retry_count     INT NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at         TIMESTAMPTZ
);
CREATE INDEX idx_outbox_pending ON gateway.outbox_events (id) WHERE status = 'pending';
```

**去重策略（关键设计点）**：不是"永久去重"，而是**带冷却窗口的去重**——同一个 URL 在
`DEDUP_COOLDOWN`（配置项，默认 24 小时）内重复丢进群，不会重复入队；超过冷却期后再次出现则视为
"用户主动要求重新抓取"，允许再次入队（呼应 RAG 侧 hash 比对——即使重新入队，如果正文没变化，
Python 侧也会在 Extractor 阶段被 hash 命中直接跳过，双重保险不浪费 Embedding 调用）。

判定逻辑（写在 `dedup.Repository.ShouldEnqueue`，在**同一个数据库事务**里和 outbox 写入一起提交）：

```sql
-- 用 UPSERT + 时间比较一次性完成"判断是否要入队"+"更新去重表"
INSERT INTO gateway.url_seen (url, first_seen_at, last_enqueued_at, seen_count)
VALUES ($1, now(), now(), 1)
ON CONFLICT (url) DO UPDATE
SET last_enqueued_at = now(),
    seen_count = gateway.url_seen.seen_count + 1
WHERE gateway.url_seen.last_enqueued_at < now() - ($2 || ' seconds')::interval
RETURNING url;
-- 如果 RETURNING 返回了行 -> 需要入队；返回 0 行（被 WHERE 挡住）-> 冷却期内，跳过
```

这一步和 outbox 插入必须在同一个 `BEGIN...COMMIT` 里，保证"判断去重"与"写 outbox"的原子性——
这正是本项目要求的 outbox 模式的核心：**业务状态变更与「待发送事件」的落库是同一个本地事务**。

### 2.4 URL 提取与归一化规则

提取（`urlx/extract.go`）：

- 正则匹配 `https?://` 开头的 token（飞书富文本里链接可能是 `post` 消息体中的 `a` 类型元素，也可能是纯文本里裸露的链接，两种都要处理）。
- 一条消息可能包含多个 URL，每个都独立走后续流程（各自判重、各自入队）。

归一化（`urlx/normalize.go`），按顺序执行：

1. scheme/host 统一小写；默认端口（80/443）去掉。
2. 去除锚点 `#fragment`。
3. 剔除已知追踪参数：`utm_*`、`spm`、`from`、`share_token`、`fbclid`、`gclid` 等（维护一份可配置的黑名单参数前缀/精确名单）。
4. 剩余 query 参数按 key 字母序重新排序后拼接（避免 `?a=1&b=2` 和 `?b=2&a=1` 被判定为不同 URL）。
5. 去除末尾多余的 `/`（根路径除外）。
6. **不做短链接展开**（如 `t.cn`、`dwz.cn`）——列为已知限制，第一期不做，后续如需要可在 Fetcher 阶段
   （Python 侧，遇到 3xx 直接跟随重定向即可覆盖大部分场景）自然解决，不需要在 Go 侧增加网络往返。

### 2.5 Relay 设计

- 独立 goroutine，固定周期（如 500ms）+ 事件触发（写完 outbox 后 channel 通知）双触发，减少空轮询延迟。
- 每次取一批 `status='pending'` 的行（`ORDER BY id LIMIT 100`，`FOR UPDATE SKIP LOCKED` 为未来多实例部署预留）。
- 调用幂等 Kafka Producer（`enable.idempotence=true`, `acks=all`）发送，**用 outbox 的自增 `id` 或 `message_key` 做业务去重的第二道防线**（Kafka 生产者幂等只保证不重复发送同一条消息，不保证业务层不重复——业务层去重已经在 2.3 的冷却窗口里解决）。
- 发送成功：`UPDATE ... SET status='sent', sent_at=now() WHERE id=$1`。
- 发送失败：`retry_count += 1`，超过阈值（如 10 次）写日志告警但**不删除、不放弃**，保持 `pending`，等下一轮重试
  （outbox 模式的核心承诺就是"最终一定会投递成功"，除非 Kafka 长期不可用，这属于运维问题而非代码问题）。

### 2.6 配置项（环境变量）

| 变量                                  | 说明                                     | 默认值           |
| ------------------------------------- | ---------------------------------------- | ---------------- |
| `FEISHU_APP_ID` / `FEISHU_APP_SECRET` | 飞书应用凭证                             | -                |
| `PG_DSN`                              | PostgreSQL 连接串                        | -                |
| `KAFKA_BOOTSTRAP`                     | Kafka broker 地址                        | `localhost:9092` |
| `DEDUP_COOLDOWN_SECONDS`              | 去重冷却窗口                             | `86400`          |
| `RELAY_POLL_INTERVAL_MS`              | relay 轮询间隔                           | `500`            |
| `RELAY_BATCH_SIZE`                    | relay 每批投递条数                       | `100`            |
| `RELAY_MAX_RETRY`                     | 单条消息最大重试次数（超过仅告警不丢弃） | `10`             |

### 2.7 可观测性

- 结构化日志（建议 `zap` 或 `slog`）：每条消息记录 `message_id / url / normalized_url / dedup_result / outbox_id`，
  一条消息一行日志，便于按 `message_id` grep 全链路。
- 暴露 Prometheus 指标（`promhttp` handler）：`gateway_outbox_pending_count`（定时查库更新的 gauge）、
  `gateway_relay_sent_total`、`gateway_relay_failed_total`、`gateway_url_dedup_skipped_total`。
- 健康检查：`/healthz` 检查 DB 连接 + Kafka 连接；WS 长连接断线自动重连（SDK 自带，需确认重连后不丢事件）。

---

## 3. 本地开发环境（合并 docker-compose）

在仓库根目录维护一份 `docker-compose.yml`，同时给 Go 和 Python 提供依赖：

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_DB: personal_kb
      POSTGRES_USER: kb
      POSTGRES_PASSWORD: kb
    ports: ["5432:5432"]
    volumes:
      - pgdata:/var/lib/postgresql/data

  kafka:
    image: apache/kafka:3.7.0 # KRaft 模式，无需 zookeeper
    ports: ["9092:9092"]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

volumes:
  pgdata:
```

（Qdrant 沿用 RAG 文档里的本地持久化模式 `path=./data/qdrant`，不需要单独起 Server，因此不放进 compose。）

启动后需分别执行：

```
psql $PG_DSN -f feishu-gateway/migrations/0001_init.sql
psql $PG_DSN -f rag_pipeline/db/schema.sql
```

---

## 4. 代码交付方案（分阶段任务清单，供 Coding Agent 执行）

按里程碑拆分，**每个里程碑结束都有可独立验证的产出**，Agent 应逐个完成并在每个里程碑后运行验收标准里的检查。

### M0 — 仓库脚手架

- 建 monorepo 目录（第 0 节结构）、`go.mod`、`docker-compose.yml`、根 `README.md`。
- **验收**：`docker compose up -d` 能拉起 postgres + kafka。

### M1 — 数据库迁移

- 编写 `feishu-gateway/migrations/0001_init.sql`（第 2.3 节表结构，注意 schema 前缀 `gateway.`）。
- **验收**：能对本地 Postgres 执行迁移，`\d gateway.outbox_events` 结构与设计一致。

### M2 — URL 提取与归一化（纯函数，无外部依赖）

- 实现 `internal/urlx/extract.go` + `normalize.go`。
- **验收**：单元测试覆盖——多 URL 提取、追踪参数剥离、query 排序、大小写归一、末尾斜杠等典型 case
  （建议至少 15 个 table-driven test case，覆盖 2.4 节列出的每条规则）。

### M3 — 去重 + Outbox 写入（数据库集成）

- 实现 `internal/dedup/repository.go` + `internal/outbox/repository.go`，两者在一个事务函数里组合调用
  （建议暴露 `EnqueueURL(ctx, url string) error`，内部完成"判重+写outbox"的原子操作）。
- **验收**：集成测试（用 testcontainers 或本地 postgres）验证——同一 URL 冷却期内第二次调用不产生新 outbox 行；
  冷却期外第二次调用产生新 outbox 行。

### M4 — Kafka Producer 封装

- 实现 `internal/kafkaio/producer.go`（幂等配置），只暴露 `Send(ctx, topic, key string, value []byte) error`。
- **验收**：集成测试对本地 Kafka 生产一条消息并用简单 consumer 验证能读到。

### M5 — Relay 后台循环

- 实现 `internal/relay/relay.go`：轮询 pending → 调 producer → 更新状态，失败重试计数。
- **验收**：手动插入几条 `pending` outbox 行，启动 relay，验证全部变为 `sent` 且 Kafka 侧能消费到对应消息；
  模拟 Kafka 不可用场景，验证 outbox 行保持 `pending` 且 `retry_count` 递增、进程不 panic。

### M6 — 飞书接入

- 实现 `internal/feishu/client.go` + `handler.go`：WS 连接、事件订阅、消息内容解析。
- 将 handler 与 M2/M3 串起来：收到消息 → 提取 URL → 归一化 → `EnqueueURL`。
- **验收**：用飞书开放平台的事件模拟/测试群实际发一条含链接的消息，确认最终 Kafka `rag.url.ingest`
  topic 收到一条 payload 结构正确的消息（对照第 1 节 schema）。

### M7 — 主程序装配 + 配置

- `cmd/gateway/main.go`：读取配置、初始化各组件、启动 ws-listener 和 relay 两个 goroutine、优雅退出（收到 SIGTERM 时
  等待 relay 当前批次处理完再退出，避免消息丢失或状态不一致）。
- **验收**：`go run ./cmd/gateway` 全链路可跑通（飞书群丢链接 → Kafka 收到消息），docker Dockerfile 能构建镜像。

### M8 — 可观测性

- 接入结构化日志、Prometheus `/metrics`、`/healthz`。
- **验收**：`/metrics` 暴露第 2.7 节列出的指标，能在 grep 日志时通过 `message_id` 串起单条消息全链路。

### M9 — 端到端联调（Go + Python 全链路）

- 起完整 docker-compose（Postgres + Kafka），先跑通 Go 侧 M0-M8，再单独跑 `rag_pipeline` 的三个消费者服务
  （Fetcher/Extractor/Embedder，按 RAG 文档已有设计，不在本文档重复展开）。
- **验收**：飞书群丢一条真实链接，最终能在本地 Qdrant collection `tech_blog_kb` 里查到对应 chunk，
  且 `gateway.outbox_events` 与 `rag.url_state`（Python 侧表）状态均正确流转到终态。

---

## 5. 已知限制 / 后续可扩展项（明确写出，避免被误认为遗漏）

- 短链接不展开（见 2.4），如需要可在 Python Fetcher 阶段通过跟随 HTTP 重定向自然覆盖。
- `priority` 字段目前 Go 侧固定写死默认值，暂无差异化调度（比如"群管理员发的链接优先处理"），
  预留字段位置，后续要做时只需改 Go 侧赋值逻辑，Python 侧 schema 不需要变。
- Relay 目前设计为单实例运行（`SKIP LOCKED` 已预留但未强制要求多实例并发安全的全部测试），
  个人项目单实例足够，多实例横向扩展留作后续需要时补充测试。
- 飞书消息类型第一期只处理 `text`，卡片消息、图片消息暂不解析其中链接。
