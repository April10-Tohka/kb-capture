# 项目文档：kb-capture 技术选型与全链路流程

> 适用版本：截至 2026-07-26（LangChain 离线重构 + 在线 RAG 模块化落地后）。
> 本文聚焦 **技术选型** 与 **全链路流程**，是 `docs/architecture.md` 的更新与补充；其中离线链路、在线 RAG 链路已按本期重构刷新（`architecture.md` 仍为 2026-07-17 旧稿，部分描述已过时，详见 §5）。

---

## 0. 项目定位（一句话）

一个**飞书群驱动的个人知识库抓取 Agent**：

飞书群丢链接 → 自动抓取正文 → Gemini 生成结构化 Markdown 笔记 → **主存 PostgreSQL（权威源）** + 派生输出（飞书知识库 Wiki + 本地 Obsidian）→ 向量化（Qdrant 双向量）支持 RAG → 在飞书群 @机器人 提问，机器人回带引用的答案。

**设计铁律**：PostgreSQL 是唯一权威源；飞书 Wiki / Obsidian / Qdrant 都是「派生副本」。PG 里的 `notes` 丢了才是真丢，派生输出失败只记 `sync_*=failed` / `rag_status='failed'`，不影响笔记本身。

---

## 1. 技术选型

### 1.1 选型总览

| 层                    | 技术                                                  | 版本                                                                          | 说明                                                                                                    |
| --------------------- | ----------------------------------------------------- | ----------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| 基础设施语言          | **Go**                                                | 1.22+                                                                         | 飞书 WS 接入、URL 校验去重、Outbox、Kafka 中继/补偿/重试调度                                            |
| AI / 数据语言         | **Python**                                            | 3.13                                                                          | 抓取、Gemini 笔记生成、PG 落库、飞书 Wiki 写入、Obsidian 写入、向量化、RAG 检索                         |
| 消息队列              | **Apache Kafka**                                      | 4.3.1（官方 `apache/kafka` 镜像，KRaft 单节点免 Zookeeper）                   | 解耦「抓取指令」与「处理」，提供重试/DLQ 基础                                                           |
| 数据库                | **PostgreSQL**                                        | 16                                                                            | system of record，存 notes / tasks / chunks / outbox / rag_questions                                    |
| 向量库                | **Qdrant**                                            | 1.18                                                                          | 笔记分块向量存储，原生支持「命名多向量」实现 Hybrid（稠密+稀疏）                                        |
| LLM / Embedding       | **Google Gemini**                                     | `gemini-2.5-flash` 生成；`gemini-embedding-001` embedding（@1536 维）         | 单一 API key 覆盖生成与向量化；`output_dimensionality` 可调省存储                                       |
| 稀疏向量              | **fastembed** `SparseTextEmbedding`                   | `prithivida/Splade_PP_en_v1`                                                  | 补齐 Hybrid 检索的稀疏一路，离线阶段直写                                                                |
| RAG 框架              | **LangChain**                                         | `langchain-google-genai` / `langchain-text-splitters` / `langchain-community` | 模块化、可组合；online / offline 共享公共原语                                                           |
| 重排模型              | **BAAI/bge-reranker-v2-m3**                           | Cross-encoder                                                                 | 多语言、中文友好；Hybrid 融合后精排提升相关性                                                           |
| 飞书接入              | 飞书开放平台（**国际版 `larksuite.com`**）`lark-oapi` | —                                                                             | 群消息 WS 事件 + 发消息回群                                                                             |
| 检索服务（历史/可选） | **FastAPI + Uvicorn**                                 | —                                                                             | `/retrieve` `/ask` `/health`；现在线 RAG 已演进为 `feishu.rag` Kafka 往返，FastAPI 仍可作独立 HTTP 入口 |
| 可视化治理            | **AKHQ**                                              | —                                                                             | Kafka Web 面板（topic / 消费组 lag / 消息内容）                                                         |
| 编排                  | **docker-compose** + 三个终端脚本                     | —                                                                             | infra / go / python 分开跑                                                                              |

### 1.2 选型理由（为什么是它们）

- **Go 管基础设施、Python 管 AI**：Go 的原生 Kafka 客户端 + goroutine 并发模型适合常驻网关（飞书 WS 长连接、Outbox 双写、中继/补偿循环）；Python 是 LangChain / Gemini / fastembed 生态主场，AI 代码迭代快。
- **Kafka 用官方 `apache/kafka` 镜像（非 bitnami）+ KRaft**：官方镜像的 `KAFKA_*` 环境变量直接映射到 `server.properties`，更贴合；KRaft 免 Zookeeper，单机运维极简。**双 listener**：`INTERNAL=kafka:9092`（容器间）/ `EXTERNAL=localhost:9093`（WSL 宿主进程），`KAFKA_ADVERTISED_HOST=localhost`（原生 WSL 解析不到 `host.docker.internal`）。
- **PostgreSQL 唯一权威源 + `golang-migrate` 建表（迁移 0001~0008）**：关系型存结构化笔记 + 任务 + 分块 + 幂等；落库与 `tasks.status='done'` 同事务提交，保证原子性。
- **Qdrant 替代 Milvus**：Milvus 线上 8G+ 内存/成本高；Qdrant 轻量（10 万向量仅几百 MB），且原生支持「未命名稠密向量 + 命名稀疏向量（`text-sparse`）」实现 Hybrid。
- **Gemini 单 key 通吃 LLM + Embedding**：`gemini-2.5-flash` 做笔记生成与答案合成，`gemini-embedding-001` 做稠密向量（`output_dimensionality=1536` 压维省存储）。
- **fastembed 稀疏向量**：离线 `embedder` 直接产出 SPLADE 稀疏向量写入 `text-sparse`，新笔记不再依赖 `backfill_sparse.py` 补稀疏；online Hybrid 端到端生效。
- **LangChain 模块化**：online 与 offline 各自把单一职责拆成独立模块（router / vectorize / hybrid_retriever / reranker / generator / citations；extractor / summarizer / chunker / metadata / embedder / indexer / sync），pipeline 只做「编排」。公共原语（embeddings / llm / text_splitters）抽到 `rag/common/`，**online 与 offline 共享但代码互不复用**（边界清晰，离线重构零改动 online）。
- **bge-reranker-v2-m3 重排**：Hybrid 融合后的候选集用 Cross-encoder 精排到 `top_k`，显著提升答案相关性（中文友好）。
- **飞书 `lark-oapi`（国际版）**：Go 管 WS 收事件与发消息回群，Python 只负责「算」。

### 1.3 关键设计决策

1. **存储主权**：PG 唯一权威源；飞书 Wiki / Obsidian / Qdrant 为派生副本。派生失败只标 `failed`，不影响笔记本身。
2. **Outbox 模式（最终一致）**：Go 先把「要发 Kafka 的事件」写 `outbox` 表，`relay` 后台循环扫它投递并标 `sent`，保证「DB 写入」与「事件发出」最终一致。
3. **三级处理链路（Porter / Worker / Retry）**：原单线程 `consumer.py` 既消费又处理，单条外部调用卡住会阻塞整条流。拆为：Porter 只转发（毫秒级、几乎不崩）、Worker 线程池并发处理、Retry 延迟层用 `retry_at` 时间戳退避重投。每条消息有请求超时 + 墙钟超时（`WORKER_PROCESS_TIMEOUT`）兜底。
4. **离线 / 在线边界**：offline 不复用 online 代码，仅共享 `rag/common` 公共 LangChain 原语；online 零改动。
5. **在线 RAG 契约最小**：意图分类（A/B/C）仅在 Python 内部使用，**不进飞书 payload**；Go 只负责飞书 I/O 与结果 patch。
6. **飞书 I/O 归 Go**：Go 绝写飞书 Wiki / Obsidian（那是 Python 的活），Go 只发事件 / patch 消息。

---

## 2. 全链路流程

### 2.1 整体架构图

```mermaid
flowchart LR
  subgraph 飞书
    FG[飞书群]
  end
  subgraph Go[Go go-service 常驻]
    WS[飞书 WS 收事件]
    ING[ingest 校验+去重+Outbox]
    REL[relay outbox→Kafka]
    COMP[compensate 扫 sync_failed]
    RC[RunResultConsumer patch 消息]
    REC[Reconciler 兜底]
  end
  subgraph Kafka[Apache Kafka KRaft]
    T1[article.tasks]
    T2[article.tasks.process]
    T3[article.tasks.retry / dlq]
    T4[feishu.rag]
    T5[feishu.rag.results]
    T6[article.sync]
  end
  subgraph Py[Python 常驻进程]
    PORTER[consumer.py Porter]
    WORKER[worker_process.py Worker]
    RAGW[worker_rag.py]
  end
  subgraph Offline[rag.offline 流水线]
    OF[run_full: ①② 抓取+Gemini → ③ 落库 → ④⑤ 同步 → ⑥ 分块 → ⑦ 向量化 → ⑧ 入库]
  end
  subgraph Online[rag.online RAGPipeline]
    ON[run: ①Router ②向量化 ③Hybrid ④重排 ⑤引用 ⑥生成]
  end
  PG[(PostgreSQL 权威源)]
  QD[(Qdrant kb_notes 双向量)]
  WIKI[飞书 Wiki]
  OBS[Obsidian]

  FG --> WS --> ING --> REL --> T1
  T1 --> PORTER --> T2
  T2 --> WORKER --> OF
  OF -->|③| PG
  OF -->|④| WIKI
  OF -->|⑤| OBS
  OF -->|⑧| QD
  WORKER -.失败.-> T3
  COMP --> T6
  T6 -.重推.-> OF

  FG -->|@机器人 提问| WS --> T4
  T4 --> RAGW --> ON
  ON --> QD
  ON --> T5
  T5 --> RC --> FG
  REC --> FG

```

### 2.2 离线链路（写入知识库）

**触发**：飞书群丢一条含 URL 的消息 → Go `ingest` 校验 + `url_hash` 去重 + Outbox 双写 → `relay` 扫 outbox 投递 `article.tasks` → **Porter**（`consumer.py`）极速转发到 `article.tasks.process` → **Worker**（`worker_process.py`，`ThreadPoolExecutor` 默认 4 线程）并发消费 → `rag.offline.pipeline.run_full(task_id, url, source)`。

`run_full` 显式串联 8 个单一职责节点（offline 不复用 online，仅共享 `rag/common`）：

| 节点                | 模块                                 | 实现                                                                                                                                                                                     |
| ------------------- | ------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ① 抓取（ETL）       | `extractor.fetch`                    | httpx + bs4 + readability；微信直取 `#js_content`，其余回落 readability；按噪声词判定拦截（重试 1 次）；薄页面（`< MIN_RICH_LEN=80`）降级                                                |
| ② Gemini 结构化笔记 | `summarizer.generate`                | `ChatGoogleGenerativeAI` 强制 JSON → `{title, tags, ai_summary, my_thoughts, qa[], markdown}`；薄页面走 `build_lightweight_note` 不调 LLM                                                |
| ③ 落库              | `pipeline._persist`                  | `INSERT notes` + 置 `tasks.status='done'`，**同事务提交**（契约不变）                                                                                                                    |
| ④+⑤ 同步派生        | `sync.sync_feishu` / `sync_obsidian` | 复用 `worker/stages/d_push_feishu` + `e_write_obsidian`（非 online，允许复用）；失败只标 `sync_*=failed`                                                                                 |
| ⑥ 分块              | `chunker.chunk_note`                 | `langchain_text_splitters`（`MarkdownHeaderTextSplitter` + `RecursiveCharacterTextSplitter`，中文分隔符）替代旧正则；`summary` / `section` / `qa` 三类 chunk，`embed_text` 前置标题      |
| ⑦ 向量化            | `embedder.embed_chunks`              | 稠密 `GoogleGenerativeAIEmbeddings`(RETRIEVAL_DOCUMENT) + **稀疏 `fastembed.SparseTextEmbedding`**（写 `text-sparse`）—— 补齐 Hybrid 缺路                                                |
| ⑧ 入库              | `indexer.index_note`                 | `ensure_collection`（稠密+稀疏双向量）→ 按 `note_id` 删旧点（幂等）→ upsert 双向量 `PointStruct`（确定性 `uuid5` point id）→ `replace_chunks` 写 `chunks` 表 → 置 `rag_status='success'` |

**失败路由**：①/②/③ 抛 `ProcessingError(retryable)` → Worker 按 `retry_count` 发 `article.tasks.retry`（指数退避 2/4/8/16s 上限 60s）→ 超限/不可重试进 `article.tasks.dlq`；④⑤/⑥~⑧ 失败不致命（笔记已落库），只标 `failed`。

### 2.3 在线链路（RAG 问答）

**触发**：飞书群 @机器人 或发问 → Go `feishu WS` 收事件 → `rag_flow` 识别 RAG 意图 → 发 `feishu.rag`（Kafka，Go 管飞书 I/O）→ **Python `worker_rag.py`** 消费 → `rag.online.pipeline.RAGPipeline.run(query)`：

| 步骤              | 模块                               | 实现                                                                        |
| ----------------- | ---------------------------------- | --------------------------------------------------------------------------- |
| ① 意图 Router     | `router.IntentRouter`              | 分类 A/B/C → 决定人设 + 候选窗口（意图仅内部用，不进飞书 payload）          |
| ② 查询向量化      | `vectorize.vectorize_query`        | 稠密 + 稀疏 `QueryVectors`                                                  |
| ③ Hybrid 检索     | `hybrid_retriever.hybrid_retrieve` | 稠密 + 稀疏 RRF 融合，取候选窗口                                            |
| ④ 重排            | `reranker.Reranker`                | `bge-reranker-v2-m3` Cross-encoder → 最终 `top_k`（默认 5）                 |
| ⑤ 拼上下文 + 引用 | `citations`                        | 构造 `context` + 引用列表                                                   |
| ⑥ 答案生成        | `generator.generate`               | `ChatGoogleGenerativeAI` 按人设生成；失败降级返回「检索到但无法总结」+ 片段 |

→ 回传 `feishu.rag.results` → **Go `RunResultConsumer`** patch 飞书原消息（答案 + 引用）→ **Go `Reconciler`** 做超时/补发兜底。`pg` 是权威源，`qdrant` 是检索索引。

### 2.4 补偿链路

Go `compensate` 后台循环扫 `notes`（飞书/Obsidian 同步 `sync_*_status='failed'`）→ 发 `article.sync` → 重新派生（飞书/Obsidian 重推）。幂等跳过路径 `run_rag` / `sync_derivatives` 可补跑 ⑥~⑧ / ④+⑤。

### 2.5 Kafka Topics

| Topic                   | 生产者                 | 消费者                     | 用途                                       |
| ----------------------- | ---------------------- | -------------------------- | ------------------------------------------ |
| `article.tasks`         | Go `relay`             | Porter `consumer.py`       | 摄取指令入口（key=url_hash），只转发不处理 |
| `article.tasks.process` | Porter / Retry         | Worker `worker_process.py` | 真正干活的 topic                           |
| `article.tasks.retry`   | Worker                 | Retry `worker_retry.py`    | 延迟重试缓冲（`retry_at` 时间戳退避）      |
| `article.tasks.dlq`     | Worker                 | 人工/治理                  | 摄取超限死信                               |
| `article.sync`          | Go `compensate`        | （预留/重推）              | 派生输出补偿事件                           |
| `notes.sync.dlq`        | （预留）               | 人工/治理                  | 同步死信                                   |
| `feishu.rag`            | Go `rag_flow`          | Python `worker_rag.py`     | @机器人 问答请求                           |
| `feishu.rag.results`    | Python `worker_rag.py` | Go `RunResultConsumer`     | 问答结果（patch 飞书消息）                 |

由 `deploy/kafka/init-topics.sh` 在 `kafka-init` 容器启动时创建（`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`）。Topic 名在 `python/common/topics.py` 与 `go/internal/kafka/topics.go` 双份定义，必须保持一致。

### 2.6 数据模型

**PostgreSQL（权威源，迁移 0001~0008）**

| 表              | 用途                                                                                                                                                                                         |
| --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `notes`         | 笔记主表：`title` / `source_url` / `markdown` / `tags` / `ai_summary` / `my_thoughts` / `qa` / `feishu_url` / `obsidian_path` / `sync_feishu_status` / `sync_obsidian_status` / `rag_status` |
| `tasks`         | 摄取任务：`url_hash` / `source` / `status` / `retry_count` / `last_error`（与 notes 1:1）                                                                                                    |
| `chunks`        | 分块：`note_id` / `chunk_index` / `chunk_type` / `heading` / `content` / `qdrant_id`（RAG 检索粒度，PG 内可查）                                                                              |
| `outbox`        | 发件箱：Go 先把事件写这里，`relay` 扫它投递（最终一致）                                                                                                                                      |
| `rag_questions` | 在线问答记录（迁移 0008 新增，含 `rag_question_status` 枚举）                                                                                                                                |

> 注：旧 `processed_commands` 幂等表已在迁移 **0007** 废弃（在线 RAG 改为 `feishu.rag` Kafka 往返 + Go 侧结果消费者 patch，不再需要 Python 侧命令幂等表）。

**Qdrant（检索索引）**

- 集合 `kb_notes`，**双向量**：稠密（默认/未命名）+ 稀疏（`text-sparse`）。
- Payload：`note_id` / `task_id` / `title` / `source_url` / `chunk_type` / `heading` / `content` / `tags` / `keywords`。

### 2.7 当前目录结构

```
kb-capture/
├── go/                                # Go 基础设施服务 go-service
│   ├── cmd/go-service/main.go         # 入口：PG/Kafka/飞书WS/relay/compensate/结果消费者/Reconciler
│   └── internal/
│       ├── ingest/                    # 校验 + url_hash 去重 + Outbox 双写
│       ├── relay/                     # outbox(pending) → Kafka
│       ├── compensate/                # notes(sync_failed) → article.sync 补偿
│       ├── feishu/                    # WS 客户端 + rag_flow + rag_result_consumer + reconciler + 命令解析
│       ├── kafka/                     # producer / topics 常量
│       ├── repo/                      # db 访问层
│       ├── db/ config/ validate/      # 连接池 / 配置 / 校验
├── python/                            # Python AI worker + 检索
│   ├── common/                        # config / db / repo_notes / repo_tasks / topics / feishu_client / kafka_producer
│   ├── worker/
│   │   ├── process.py                 # 文章摄取流水线入口（委托 rag.offline.pipeline）
│   │   ├── worker_process.py          # 【Worker】线程池并发消费 article.tasks.process（重试/DLQ）
│   │   ├── consumer.py                # 【Porter】article.tasks → article.tasks.process
│   │   ├── worker_retry.py            # 【延迟层】article.tasks.retry 退避重投
│   │   ├── worker_rag.py              # 消费 feishu.rag → RAGPipeline → 发 feishu.rag.results
│   │   ├── worker_sync.py             # 同步补偿重推
│   │   └── stages/                    # d_push_feishu / e_write_obsidian（被 offline/sync 复用）
│   ├── rag/
│   │   ├── common/                    # 公共 LangChain 原语：embeddings / llm / text_splitters
│   │   ├── offline/                   # 离线链路：config/extractor/summarizer/chunker/metadata/embedder/indexer/sync/pipeline
│   │   ├── online/                    # 在线 RAG：router/vectorize/hybrid_retriever/reranker/citations/generator/prompts/pipeline/vectorstore/embeddings
│   │   ├── retrieve.py                # 在线门面（ask → RAGPipeline.run）
│   │   └── embed.py                   # 旧 embedding 封装（保留兼容）
│   ├── api/server.py                  # FastAPI 检索服务（可选 HTTP 入口）
│   └── requirements.txt
├── deploy/
│   ├── docker-compose.yml             # postgres/kafka/kafka-init/qdrant/migrate/akhq
│   ├── .env / .env.example
│   ├── kafka/init-topics.sh
│   └── migrations/                    # 0001~0008 SQL（golang-migrate 建表唯一入口）
├── scripts/                           # start_infra / start_go / start_python
└── docs/
    ├── architecture.md                # 总览（2026-07-17 旧稿）
    ├── project.md                     # 本文
    ├── rag-online-design.md           # 在线 RAG 设计
    ├── rag-at-bot-design.md           # @机器人 设计
    └── sessions/S-001.md              # Session Report
```

---

## 3. 部署与运行

```bash
# 1) 基础设施（从仓库根，无需 cd deploy）
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up -d
#   等 kb-postgres / kb-kafka Healthy（migrate / kafka-init 会自动跑完建表+建 topic）

# 2) Go 服务
cd go && go run ./cmd/go-service

# 3) Python（多个常驻进程：api + router/worker_rag + porter + worker + retry）
cd python && source venv/bin/activate
python worker/consumer.py &        # Porter
python worker/worker_process.py &  # Worker
python worker/worker_rag.py &      # 在线 RAG 消费
python worker/worker_retry.py &    # 延迟重试
# （api/server.py 可选单独起）
```

**关键配置（`deploy/.env`，Go 与 Python 共用）**：`POSTGRES_*`、`KAFKA_BROKER=localhost:9093`、`GEMINI_API_KEY` / `GEMINI_MODEL=gemini-2.5-flash`、`EMBEDDING_MODEL=gemini-embedding-001` / `EMBEDDING_DIM=1536`、`OBSIDIAN_DIR`、`LARK_APP_ID` / `LARK_APP_SECRET` / `LARK_WIKI_SPACE_ID` / `LARK_WIKI_PARENT_NODE_TOKEN`、`QDRANT_HOST=localhost` / `QDRANT_PORT=6333`、`WORKER_CONCURRENCY=4` / `WORKER_PROCESS_TIMEOUT=180`、各请求超时 `HTTP_TIMEOUT` / `GEMINI_TIMEOUT` / `QDRANT_TIMEOUT` / `FEISHU_TIMEOUT_MS`。

**依赖（Python）**：`langchain-google-genai` / `langchain-text-splitters` / `langchain-community` / `fastembed` / `httpx` / `bs4` / `readability` / `psycopg` / `qdrant-client` / `lark-oapi` / `kafka-python` / `python-dotenv`（详见 `python/requirements.txt`）。

---

## 4. 可靠性要点（速查）

- **三级链路 + 超时兜底**：Porter 只转发，消费进度永远向前；Worker 线程池并发；Gemini/Qdrant/飞书/httpx 全部请求超时 + `WORKER_PROCESS_TIMEOUT` 墙钟兜底。
- **幂等**：`notes` 按 `task_id` 唯一；Qdrant 按 `note_id` 删旧点 + 确定性 `uuid5` point id；`article.tasks` 按 `url_hash` 去重。
- **派生容错**：飞书/Obsidian/Qdrant 任一失败不影响已落库笔记；`compensate` 扫 `sync_failed` 重推。
- **在线降级**：生成失败返回「检索到但无法总结」+ 片段；无命中返回提示语。

---

## 5. 与 `docs/architecture.md` 的差异（重要）

`architecture.md` 写于 2026-07-17，以下已变化，**以本文为准**：

1. **离线链路已从 `worker/stages/{a_fetch,b_generate,c_persist,f_rag}` 重构为 `rag/offline/`**（LangChain，2026-07-26）。旧四文件已删除；`d_push_feishu` / `e_write_obsidian` 保留并被 `offline/sync` 复用。
2. **在线 RAG 已从 `feishu_router` 消费 `feishu.commands` 演进为 `feishu.rag` Kafka 往返**：Go `rag_flow` 发请求、Python `worker_rag` 消费、`feishu.rag.results` 回传、Go `RunResultConsumer` patch 消息。相应的 `processed_commands` 幂等表已在迁移 **0007** 废弃。
3. **向量化升级为双向量**：离线 `embedder` 直写稠密 + 稀疏（`text-sparse`），新笔记不再依赖 `backfill_sparse.py`；online `hybrid_retriever` 直接使用。
4. **公共 LangChain 原语抽到 `rag/common/`**，online/offline 共享但代码互不复用。
5. **数据库迁移已到 0008**（`rag_questions` + `rag_question_status` 枚举），建表规范入口仍是 `golang-migrate`。

---

_文档生成日期：2026-07-26。代码为准，如有变动以各文件顶部 docstring 与 `docs/sessions/` 为准。_
