# 知识库素材抓取助手 — 架构设计文档（定稿）

> 状态：设计阶段完成，6 个决策分支全部闭环。
> 目标：把「飞书群消息 → 抓取清洗 → Gemini 生成笔记 → 飞书知识库 + 本地 Obsidian」的 demo 脚本，重构为一套体现后端工程能力的**个人知识库系统**（按企业级写法落地，但并发量按个人使用评估）。
> 本文档即实施蓝图与面试讲解稿。

---

## 0. 项目定位与原始流程

原 `main.py` 是一个单机 Python 脚本：

```
飞书群消息
  → 同步回调取 URL → 开线程跑异步管线
  → 抓取清洗 → Gemini 生成笔记
  → 飞书知识库(主存) + 本地 Obsidian(备份)
```

升级目标：从「单机脚本」演进为「高可靠后台 + 智能检索知识库」，补充后端技术栈（Go / Kafka / PostgreSQL / Milvus）。

---

## 1. 技术栈与分工

| 组件 | 角色 | 负责人（语言） |
|---|---|---|
| 飞书长连接 / 事件接收 | 接收群消息、校验、去重、投递 | **Go** |
| 参数校验、URL 去重 | 查 Postgres、防双投 | **Go** |
| Transactional Outbox + relay | 事务落库、可靠推 Kafka | **Go** |
| 定时补偿扫描 | 扫 `sync_*_status='failed'` 重投同步事件 | **Go** |
| Kafka 消费 / ACK | 消费任务、落库、提交 offset | **Python** |
| 网页抓取 + 清洗 | readability / 微信特判 | **Python** |
| Gemini 生成笔记 + 嵌入 | 笔记、Q&A、embedding | **Python** |
| 写飞书 Wiki / 写 Obsidian | 派生输出（唯一写入方） | **Python** |
| RAG 入库（Milvus）+ 检索服务 | 切片、向量、FastAPI `/search` `/ask` | **Python** |
| PostgreSQL | 唯一系统权威源（system of record） | 共享 |
| Kafka（KRaft，免 ZK） | 异步任务队列 + DLQ | 共享 |
| Milvus standalone | 向量存储 | 共享 |

**核心边界铁律**：Go 只做基础设施，**绝不直接调用飞书 API，也绝不写 Obsidian**；所有「写入飞书 / 写本地文件」的操作恒为 Python 职责，避免同一逻辑双端实现、产生分歧。

---

## 2. 存储主权与数据模型

### 2.1 主权划分

- **Postgres = 唯一 system of record**。任务生命周期、规范笔记、同步状态、RAG 状态全部以它为准。
- **飞书 Wiki 文档、Obsidian `.md` 降级为「从 Postgres 派生的可读副本」**。
  - 重试 / 重放时，直接拿 Postgres 里已存的 `markdown` 重新推飞书 / Obsidian，**无需重新调用 Gemini**（省钱、省时、天生幂等）。
  - 任一外部写入失败，数据不丢——Postgres 仍在，事后可补推。

### 2.2 表结构（4 张核心表）

```mermaid
erDiagram
  tasks ||--o| notes : "1:1 (task_id FK UNIQUE)"
  notes ||--o{ chunks : "1:N (note_id FK)"
  tasks ||--o{ outbox : "1:N 同事务写"

  tasks {
    uuid id PK
    text url
    text url_hash UK "去重+并发安全键"
    text source "微信推文/X/网页"
    task_status status "pending|processing|done|failed|dead|retry_scheduled"
    int retry_count "DEFAULT 0"
    text last_error
    jsonb payload "原始飞书事件上下文"
    timestamptz created_at
    timestamptz updated_at
    timestamptz next_attempt_at "调度式重试用"
  }

  notes {
    uuid id PK
    uuid task_id FK UK "幂等:同一任务不生成两份笔记"
    text title
    text source_url
    text markdown "规范笔记正文"
    text[] tags
    text ai_summary
    jsonb qa_jsonb "面试Q&A:[{question,answer,tags}]"
    text feishu_url "飞书文档链接"
    text obsidian_path "本地md路径"
    sync_status sync_feishu_status "pending|success|failed"
    sync_status sync_obsidian_status "pending|success|failed"
    rag_status rag_status "pending|success|failed(仅Python自用)"
    timestamptz created_at
  }

  chunks {
    uuid id PK
    uuid note_id FK
    int chunk_index
    text content
    text milvus_id "对应Milvus entity id"
  }

  outbox {
    uuid id PK
    text topic "article.tasks/sync"
    text key "=url_hash"
    jsonb payload
    outbox_status status "pending|sent"
    timestamptz created_at
    timestamptz sent_at
  }
```

**关键设计点**

- **去重 + 并发安全**：`tasks.url_hash` 建唯一索引。Go 先 `SELECT` 查重；若两条同 URL 并发进入，第二条插入触发 `UniqueViolation`，直接吞掉当重复处理，不会双发 Kafka、不会双建飞书文档。不另建 `urls` 去重表。
- **「本地消息表」即 `tasks` 表本身**——它是保证「推文不丢」的持久记录。
- **`chunks` 只存 `milvus_id` 引用**，真正向量在 Milvus（独立向量库，非 pgvector）。
- **`notes.sync_*_status` / `rag_status`** 把「渲染输出」与「索引状态」显式建模，支撑异步补偿与可重放。

---

## 3. 可靠任务流：Outbox + Kafka + ACK + 重试 + DLQ

### 3.1 双写一致性（Transactional Outbox）

Go 收到飞书事件后，**`tasks` 行与 `outbox` 行在同一次 DB 事务中提交**。relay 协程轮询 `outbox WHERE status=pending` 推 Kafka，成功后再 `UPDATE outbox SET status=sent`。

- 崩溃安全：Kafka 幂等生产者 + `key=url_hash`；若「发了没来得及标 sent」就崩，重启重发，Python 消费端靠 `url_hash/task_id` 幂等去重，安全。
- 绝不会出现「Kafka 有但 DB 无」或反之的半截状态。

### 3.2 Kafka 拓扑（4 个 topic，partition key = `url_hash`）

```mermaid
flowchart LR
  subgraph PRODUCER[Go]
    EV[飞书事件] --> CHK{校验/去重}
    CHK -->|新URL| TX[(事务写 tasks+outbox)]
    TX --> RELAY[relay 协程]
  end
  RELAY -->|poll pending outbox| T[article.tasks]
  RELAY -->|补偿 sync| S[article.sync]

  subgraph PY[Python Worker]
    T --> W[消费组 article-workers]
    W -->|失败重试| RT[article.tasks.retry]
    RT --> W
    W -->|耗尽重试| DLQ[article.tasks.dlq]
    S --> WS[同步消费:重推飞书/Obsidian]
  end
  DLQ -.监控.-> DEAD[(Postgres status=dead)]
```

| Topic | 用途 | 生产者 | 消费者 |
|---|---|---|---|
| `article.tasks` | 主摄取 | Go relay | Python `article-workers` |
| `article.tasks.retry` | 重试（backoff） | 调度器（重投） | Python `article-workers` |
| `article.tasks.dlq` | 死信 | Python（耗尽重试） | 人工/监控 |
| `article.sync` | 补偿同步 | Go 补偿扫描 | Python 同步消费 |

### 3.3 ACK 顺序（防丢消息铁律）

Python 处理完 → **先落 `task.status=done` 到 Postgres → 再 commit Kafka offset**。
崩溃发生在两者之间 → Kafka 重投 → Python 查到已 `done` 直接跳过。绝不先 commit 再落库。

### 3.4 重试（Postgres 调度式，非 sleep）

Kafka 无原生延迟。采用 Postgres 调度式：task 置 `status=retry_scheduled` + `next_attempt_at`，调度器（Go 或 Python）捞到期任务重投 `article.tasks`，走指数退避。比「retry topic + sleep」更可控、可观测、可调窗口。

### 3.5 DLQ 双写

耗尽重试后：写入 Kafka `article.tasks.dlq` **且** 置 Postgres `status=dead`。任何一篇收藏都不会因系统异常悄无声息丢失——死信在库、在 topic 双可见，可事后人工重放。

---

## 4. Python Worker 流水线：分阶段 + 幂等

一次消费拆 6 阶段，用状态列做检查点，重投 / 重试时跳过已完成阶段：

| 阶段 | 动作 | 完成标志 |
|---|---|---|
| A 抓取清洗 | 抓网页、清洗正文 | 不落库（notes 不存在即证明未做） |
| B Gemini 生成 | 产笔记 + Q&A | `notes` 行存在（markdown 已持久化） |
| C 持久化 notes | 写 `notes` 行 | `notes` 行 |
| D 推飞书 | 建/更新飞书 Wiki 文档 | `notes.sync_feishu_status` |
| E 写 Obsidian | 写本地 `.md` | `notes.sync_obsidian_status` |
| F RAG | 切片 + Gemini embedding + 写 Milvus | `notes.rag_status` |

### 4.1 完成语义（核心规则）

- **核心链路 A→B→C→F 全成功，才置 `tasks.status=done`**。RAG 是知识库本体，失败=笔记不可检索，应进重试直到成功或 dead。
- **同步 D/E 是「渲染输出」，不阻塞 done**：主流程尽力推，失败只置 `sync_*_status=failed`，交给 Go 补偿异步重推。外部 API 抖动不拖垮主任务生命周期。

### 4.2 幂等恢复（天然防重）

Python 消费时先查状态：
- `notes` 存在 → 跳过 A/B（**无需重调 Gemini**）
- `sync_feishu_status=success` → 跳过 D
- `sync_obsidian_status=success` → 跳过 E
- `rag_status≠success` 或对应 `chunks` 为空 → 只补 F

```mermaid
sequenceDiagram
  participant K as Kafka article.tasks
  participant W as Python Worker
  participant PG as PostgreSQL
  participant FE as 飞书 Wiki
  participant OB as Obsidian
  participant MV as Milvus

  K->>W: 投递 URL 任务(url_hash)
  W->>PG: 查 task/notes 状态
  alt notes 不存在
    W->>W: A 抓取清洗
    W->>W: B Gemini 生成笔记+Q&A
    W->>PG: C 写 notes(含markdown)
  else notes 存在
    W-->>W: 跳过 A/B
  end
  W->>PG: 尽力 D 推飞书 → sync_feishu_status
  W->>PG: 尽力 E 写 Obsidian → sync_obsidian_status
  W->>MV: F 切片+embedding 写向量
  W->>PG: rag_status=success
  W->>PG: task.status=done (核心链路达成)
  W->>K: commit offset (落库成功后才提交)
```

---

## 5. RAG 闭环（ingestion + retrieval）

### 5.1 嵌入模型

- **`gemini-embedding-001` / 768 维 / COSINE / 手动归一化**。
  - Google 文档：该模型固定输出 3072 维，可截断为 768/1536/3072 不损质量；**非 3072 维须手动归一化**（本项目选 768 维，省存储）。
  - 注：`gemini-embedding-2` 才支持多模态，本项目纯文本选 001 即可。

### 5.2 切片（ingestion）

- **结构感知**：按 Markdown 标题（`##` 章节）切；超长章节再按窗口 + overlap 兜底（建议 ~600 token / overlap 80）。
- **Q&A 逐条 chunk**：Gemini 生成的每组 `{question, answer, tags}` 拆成独立 chunk，使「面试问 X 怎么答」可直接命中。
- **Milvus collection `note_chunks`**：`chunk_id`(PK) / `note_id` / `content` / `embedding`(768) / `tags`；Python 写入时同步落 PG `chunks`(含 `milvus_id`) 做对账。

### 5.3 检索侧（你原方案缺失的一半）

共用一个 **Python FastAPI 检索服务**，双模式：

| 入口 | 端点 | 返回 | 场景 |
|---|---|---|---|
| (A) CLI `query.py "一致性哈希怎么答"` | `GET /search` | 原始 top-k chunk + 笔记元数据（title/url/feishu_url/所属 Q&A） | 本地 / Claude Code 二次推理 |
| (B) 飞书命令「@bot 检索 X」 | `POST /ask` | 检索 + Gemini 合成答案，群里直接给可念的答案 | 移动场景查阅 |

```mermaid
sequenceDiagram
  participant U as 用户(飞书群)
  participant G as Go 服务
  participant API as FastAPI 检索服务
  participant MV as Milvus
  participant GE as Gemini

  U->>G: @bot 检索 <问题>
  G->>API: HTTP POST /ask {query}
  API->>MV: 同模型 embedding → top-k
  MV-->>API: chunks + note_id
  API->>GE: 检索结果 + 问题 → 合成答案
  GE-->>API: 答案文本
  API-->>G: 答案
  G-->>U: 回群(可念答案)
```

- **飞书命令路由**：Go 收到「@bot 检索 X」→ HTTP 调 FastAPI `/ask`（同步请求/响应，比走 Kafka 自然）。
- **检索增强路线**：先纯向量（COSINE），BM25 混合检索作为后续增强项。

---

## 6. 部署形态（docker-compose）

全部以 `docker-compose` 编排，monorepo 结构：

```
知识库素材抓取助手/
├── go/                # Go 服务(飞书长连接/校验/去重/outbox/relay/补偿)
├── python/            # worker + api 共享代码，两个 entrypoint
│   ├── worker/        # Kafka 消费 → 抓取/LLM/写飞书+Obsidian/RAG
│   └── api/           # FastAPI 检索服务(/search,/ask)
├── deploy/            # docker-compose.yml + SQL 迁移
│   └── migrations/    # 单一来源 schema(.sql)，避免 Go/Python 双写漂移
├── scripts/           # CLI query.py 等
└── docs/              # 本文档
```

`docker-compose` 服务清单：

| 服务 | 镜像/角色 |
|---|---|
| `postgres` | 主存储（tasks/notes/chunks/outbox） |
| `kafka` | KRaft 模式（免 Zookeeper） |
| `milvus-standalone` | 向量库（个人量足够） |
| `go-service` | 基础设施服务 |
| `python-worker` | 消费与写入 |
| `python-api` | 检索服务 |

**配置与密钥**：各服务读环境变量，密钥进 `.env`（gitignore）——顺手修复原 `main.py` 硬编码 `LARK_APP_SECRET` / `GEMINI_API_KEY` 的问题。
**Schema 归属**：单一 `deploy/migrations/*.sql`，启动时由迁移工具应用。
**可观测性**：本期**不做**（连 profile 预留也去掉），项目完成后再加 Prometheus/Grafana。

---

## 7. 实施路线（按你的路线图）

```
基础设施搭建 → RAG

1. Go 初始化：连 PostgreSQL、连 Kafka(KRaft)
2. Go 与飞书建立长连接，成功接收飞书事件
3. Go 参数校验 + URL 去重(查 Postgres url_hash)
4. Go 双写：tasks + outbox 同事务落库，relay 推 Kafka → 确保推文不丢
5. Python 从 Kafka 消费、ACK、跑 A→B→C→D→E→F 流水线
6. Python RAG 实现(切片+embedding+Milvus+检索服务)
```

每一步均可独立验证后再进下一步，降低联调复杂度。

---

## 8. 面试讲解要点（提炼）

1. **存储主权**：为什么让 Postgres 当唯一权威源，飞书/Obsidian 降为派生输出——重放无需重调大模型、外部写入失败不丢数据。
2. **双写一致性**：Transactional Outbox 解决「写 DB + 发消息」的原子性，relay 崩溃安全靠消费端幂等去重。
3. **ACK 顺序铁律**：先落库再提交 offset，崩溃重投靠状态幂等跳过。
4. **重试 / DLQ**：Postgres 调度式重试（比 sleep 可控）、死信双写保证不丢。
5. **流水线分阶段 + 幂等**：核心链路 vs 渲染输出分离，状态列做检查点。
6. **RAG 闭环**：嵌入模型选型理由、切片策略、检索侧双模式（CLI/飞书）。
7. **技术栈取舍**：个人项目按企业级写法——Kafka 而非 Redis、Milvus 而非 pgvector、Go/Python 按「基础设施 vs AI」清晰分工。

---

_文档版本：v1.0（定稿）。后续实施 Claude Code / 人工改动需回写本文档对应小节。_
