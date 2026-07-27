# 个人知识库 RAG 离线处理流程设计（技术方案 · 供 Coding Agent 实施）

## 0. 技术栈与前提

| 组件            | 选型                                                          |
| --------------- | ------------------------------------------------------------- |
| 关系数据库      | PostgreSQL（状态表、chunk 注册表、失败日志）                  |
| 向量数据库      | Qdrant                                                        |
| 消息队列        | Kafka（串联各处理阶段，天然支持失败重试/削峰/水平扩展消费者） |
| 开发语言        | Python                                                        |
| AI 框架         | LangChain（文本切分、Embedding/LLM 调用的统一封装）           |
| LLM / Embedding | Gemini（通过 `langchain-google-genai`）                       |
| 原始快照存储    | 本地文件夹 `./data/raw/`                                      |

**输入前提**：URL 已完成归一化和去重，本文档只覆盖离线阶段的抓取 → 处理 → 入库全链路。

**架构基本思路**：把离线链路拆成 3 个独立的 Kafka 消费者服务（Fetcher / Extractor / Embedder），阶段之间通过 Kafka Topic 解耦。每个服务可以独立重启、独立扩容、独立重试，任一阶段故障不影响其他阶段已处理的数据。

---

## 1. 整体流程图

```mermaid
flowchart TD
    subgraph P[URL 生产者]
        A[已归一化去重的 URL] -->|produce| T1[(Kafka Topic:<br/>rag.url.ingest)]
    end

    subgraph S1[Fetcher Service 抓取服务]
        T1 -->|consume, key=url| B[抓取 HTML<br/>httpx / Playwright降级]
        B -->|保存原始快照| RAW[(本地文件夹<br/>./data/raw/*.html)]
        B -->|失败| T2[(Kafka Topic:<br/>rag.fetch.failed)]
        B -->|成功| T3[(Kafka Topic:<br/>rag.content.fetched)]
    end

    subgraph S2[Extractor Service 提取与分块服务]
        T3 -->|consume, key=url| C[正文提取<br/>trafilatura → Markdown]
        C --> D{内容hash比对<br/>查询 PostgreSQL url_state}
        D -->|hash 未变化| PG1[(PostgreSQL<br/>更新 last_checked_time)]
        D -->|hash 变化 / 首次抓取| E[语言检测 + 质量过滤]
        E -->|低质量/无效页| T4[(Kafka Topic:<br/>rag.extract.failed)]
        E -->|通过| F[结构感知分块<br/>LangChain MarkdownHeaderTextSplitter<br/>+ RecursiveCharacterTextSplitter]
        F --> G[元数据附加<br/>生成 point_id uuid5]
        G -->|产出批量 chunk| T5[(Kafka Topic:<br/>rag.chunk.ready)]
    end

    subgraph S3[Embedder Service 向量化与入库服务]
        T5 -->|consume, key=url| H[批量 Embedding<br/>langchain-google-genai + Gemini]
        H -->|失败/限流| T6[(Kafka Topic:<br/>rag.embed.failed)]
        H --> I[Qdrant Upsert<br/>point_id 确定性写入]
        I --> J[清理旧版本 chunk<br/>diff chunk_registry]
        J --> PG2[(PostgreSQL<br/>更新 url_state + chunk_registry)]
        J --> T7[(Kafka Topic:<br/>rag.url.completed)]
    end

    subgraph DLQ[失败重试]
        T2 & T4 & T6 --> R[DLQ 定时重试消费者<br/>超过N次标记永久失败]
    end
```

---

## 2. Kafka Topic 设计

| Topic                 | Producer → Consumer           | Key   | Value（消息体要点）                                                    |
| --------------------- | ----------------------------- | ----- | ---------------------------------------------------------------------- |
| `rag.url.ingest`      | 外部入口 → Fetcher Service    | `url` | `{url, priority, enqueue_time}`                                        |
| `rag.content.fetched` | Fetcher → Extractor           | `url` | `{url, raw_html_path, fetch_time, http_status}`                        |
| `rag.fetch.failed`    | Fetcher → DLQ 消费者          | `url` | `{url, error_type, error_message, retry_count}`                        |
| `rag.chunk.ready`     | Extractor → Embedder          | `url` | `{url, content_hash, chunks: [...]}`（chunk 数组包含 text + metadata） |
| `rag.extract.failed`  | Extractor → DLQ 消费者        | `url` | `{url, error_type, error_message, retry_count}`                        |
| `rag.embed.failed`    | Embedder → DLQ 消费者         | `url` | `{url, error_type, error_message, retry_count}`                        |
| `rag.url.completed`   | Embedder → （可选下游订阅方） | `url` | `{url, chunk_count, content_hash, completed_time}`                     |

**设计要点**：

- 所有 Topic 都以 **`url` 作为消息 Key**，保证同一 URL 的所有消息落在同一分区，消费顺序有序，避免并发处理同一 URL 产生竞态。
- Consumer 采用**手动提交 offset**（处理成功后再 commit），保证"至少一次"语义下配合下游幂等写入（PostgreSQL upsert + Qdrant 确定性 point_id）实现整体的"精确一次效果"。
- `rag.chunk.ready` 消息体如果 chunk 较多导致消息过大，可只传 chunk 的文本+元数据（不含 embedding，embedding 在 Embedder Service 内计算）。
- DLQ 重试消费者建议做**指数退避重试**（重新 produce 回原 Topic），超过最大重试次数后写入 `processing_failures` 表并停止重试，等待人工介入。

---

## 3. PostgreSQL 表设计

```sql
-- URL 处理状态主表
CREATE TABLE url_state (
    url                 TEXT PRIMARY KEY,
    content_hash        TEXT,
    status              TEXT NOT NULL DEFAULT 'pending',
    -- pending / fetching / extracting / embedding / success
    -- / fetch_failed / extract_failed / embed_failed / low_quality / deleted
    title               TEXT,
    published_time      TIMESTAMPTZ,
    lang                TEXT,
    raw_html_path       TEXT,
    chunk_count         INT DEFAULT 0,
    last_crawl_time     TIMESTAMPTZ,      -- 最近一次实际重新处理（hash变化）的时间
    last_checked_time   TIMESTAMPTZ,      -- 最近一次检查（含hash命中跳过）的时间
    error_message       TEXT,
    created_at          TIMESTAMPTZ DEFAULT now(),
    updated_at          TIMESTAMPTZ DEFAULT now()
);

-- chunk 级注册表：记录每个 URL 当前在 Qdrant 中的所有 point_id
CREATE TABLE chunk_registry (
    point_id        UUID PRIMARY KEY,
    url             TEXT NOT NULL REFERENCES url_state(url) ON DELETE CASCADE,
    chunk_index     INT NOT NULL,
    section_path    TEXT,
    token_count     INT,
    created_at      TIMESTAMPTZ DEFAULT now(),
    UNIQUE (url, chunk_index)
);
CREATE INDEX idx_chunk_registry_url ON chunk_registry(url);

-- 失败日志表（覆盖所有阶段）
CREATE TABLE processing_failures (
    id              BIGSERIAL PRIMARY KEY,
    url             TEXT,
    stage           TEXT,      -- fetch / extract / chunk / embed / upsert
    error_type      TEXT,
    error_message   TEXT,
    kafka_topic     TEXT,
    kafka_offset    BIGINT,
    retry_count     INT DEFAULT 0,
    created_at      TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX idx_processing_failures_url ON processing_failures(url);
```

**增量更新的 SQL 化实现**（对应流程图中"清理旧版本 chunk"）：

```sql
-- 1. 查询该 url 上一次的 point_id 集合（Embedder Service 写入新 chunk 前先读取）
SELECT point_id, chunk_index FROM chunk_registry WHERE url = %(url)s;

-- 2. Python 侧计算 stale_point_ids = old_point_ids - new_point_ids
--    对 stale_point_ids 调用 qdrant_client.delete(...)

-- 3. 用新的 chunk 列表覆盖注册表（先删后插，或 upsert + 删除多余行）
DELETE FROM chunk_registry WHERE url = %(url)s AND point_id != ALL(%(new_point_ids)s);

INSERT INTO chunk_registry (point_id, url, chunk_index, section_path, token_count)
VALUES (%(point_id)s, %(url)s, %(chunk_index)s, %(section_path)s, %(token_count)s)
ON CONFLICT (point_id) DO UPDATE
SET chunk_index = EXCLUDED.chunk_index,
    section_path = EXCLUDED.section_path,
    token_count = EXCLUDED.token_count;
```

---

## 4. 原始快照存储（本地文件夹）

```
data/
└── raw/
    ├── {sha256(url)[:16]}.html      # 原始 HTML
    └── {sha256(url)[:16]}.meta.json # {url, fetch_time, http_status, content_type}
```

- 文件名用 `url` 的 hash 前缀而非直接编码 URL，避免特殊字符/超长路径问题。
- `.meta.json` 与 `.html` 成对存在，便于后续排查某次抓取的原始上下文，也便于重新跑提取逻辑时无需重新发请求。
- Fetcher Service 落盘成功后才 produce 到 `rag.content.fetched`，消息体中带 `raw_html_path` 供 Extractor Service 直接读取本地文件。

---

## 5. 各阶段核心实现要点

### 5.1 Fetcher Service

- `httpx.AsyncClient` 为主，正文过短或检测到 SPA 特征（如 `<div id="root">` 内容为空）时降级用 `Playwright` 重新抓取。
- 重试：仅对超时/5xx/429 重试（指数退避，最多3次），404/403 直接判定失败进 `rag.fetch.failed`。
- 落盘后更新 `url_state.status = 'fetching' → 写完成后由 Extractor 更新为下一状态`（状态机建议由每个服务在处理**开始**和**结束**时分别更新，便于监控卡在哪个阶段）。

### 5.2 Extractor Service

- 正文提取：`trafilatura.extract(html, output_format="markdown")`，失败或结果过短时用 `readability-lxml` 兜底。
- **内容去重**：对提取后的 Markdown 做归一化（去除多余空白）后 `sha256`，查 `url_state.content_hash` 比对，相同则仅更新 `last_checked_time` 并直接结束，不产出到 `rag.chunk.ready`。
- **结构感知分块**（LangChain）：
  1. `MarkdownHeaderTextSplitter`（headers_to_split_on=`[("#","h1"),("##","h2"),("###","h3")]`）做第一级切分，得到带 `section_path` 的 section 列表。
  2. 对超长 section 用 `RecursiveCharacterTextSplitter`（`length_function` 用目标 embedding 模型的 tokenizer 计数）做二级切分，`chunk_size≈500 token`，`chunk_overlap≈15%`。
  3. 代码块保护：切分前先用正则把 ` ```...``` ` 代码块替换为占位符（如 `__CODEBLOCK_0__`）存入字典，切分完成后再还原，避免代码块被从中间切断；若代码块本身超过 `chunk_size`，允许该 chunk 单独超长。
- `point_id` 生成：`uuid.uuid5(NAMESPACE, f"{url}#{chunk_index}")`，在这一步就生成好，随 chunk 一起放入 `rag.chunk.ready` 消息体，Embedder Service 不需要重新计算。

### 5.3 Embedder Service

- Embedding 调用（LangChain + Gemini）：

```python
from langchain_google_genai import GoogleGenerativeAIEmbeddings

embeddings_model = GoogleGenerativeAIEmbeddings(
    model="models/text-embedding-004",  # 具体模型名以 Google 官方文档最新为准
    task_type="RETRIEVAL_DOCUMENT",
)
vectors = embeddings_model.embed_documents([c["text"] for c in chunks])
```

> Gemini Embedding 的具体模型名 / 维度 / 速率限制请以 Google AI 官方文档实时确认，不同版本模型输出维度不同，需要与 Qdrant collection 的 `vectors_config.size` 保持一致。

- **不使用 LangChain 的 `VectorStore` 封装**（如 `QdrantVectorStore`），而是直接用 `qdrant_client` 写入——原因是需要完全掌控 `point_id`（确定性 ID 用于幂等覆盖）和 payload 结构（用于后续 filter 检索），LangChain 的 VectorStore 抽象会削弱这部分控制力。
- 批量调用建议加入限流（`asyncio.Semaphore`）与失败重试，Gemini API 调用失败（限流/超时）产出到 `rag.embed.failed`。

### 5.4 Qdrant Collection 初始化

```python
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, VectorParams, PayloadSchemaType

client = QdrantClient(path="./data/qdrant")  # 本地持久化模式，个人项目无需单独起服务

client.create_collection(
    collection_name="tech_blog_kb",
    vectors_config=VectorParams(size=768, distance=Distance.COSINE),  # size 需与所选 Gemini embedding 模型维度一致
)

client.create_payload_index("tech_blog_kb", "url", PayloadSchemaType.KEYWORD)
client.create_payload_index("tech_blog_kb", "lang", PayloadSchemaType.KEYWORD)
client.create_payload_index("tech_blog_kb", "published_time", PayloadSchemaType.DATETIME)
```

### 5.5 Chunk Payload 结构（写入 Qdrant 的 metadata）

```json
{
  "url": "https://example.com/post/123",
  "title": "深入理解 CNI 插件原理",
  "section_path": "Kubernetes 网络 > CNI 插件原理",
  "published_time": "2025-03-10",
  "crawl_time": "2026-07-27T10:00:00Z",
  "lang": "zh",
  "content_hash": "sha256...",
  "chunk_index": 3,
  "chunk_count": 12,
  "source_type": "tech_blog",
  "text": "……chunk 正文……"
}
```

---

## 6. 建议的代码目录结构（供 Coding Agent 参照实施）

```
rag_pipeline/
├── config.py                  # 环境变量: PG_DSN, KAFKA_BOOTSTRAP, GEMINI_API_KEY, QDRANT_PATH 等
├── db/
│   ├── schema.sql              # 第3节的建表语句
│   ├── models.py                # SQLAlchemy ORM 模型
│   └── repository.py            # url_state / chunk_registry 的读写封装
├── kafka_io/
│   ├── topics.py                 # Topic 名称常量
│   ├── producer.py                # 统一封装 produce
│   └── consumer_base.py           # 消费者基类：手动commit、DLQ produce封装
├── core/
│   ├── fetch.py                    # httpx + Playwright 降级逻辑
│   ├── extract.py                   # trafilatura 提取 → Markdown
│   ├── chunk.py                      # LangChain 分块 + 代码块保护 + point_id生成
│   ├── metadata.py                    # 元数据组装
│   ├── embedding.py                    # langchain-google-genai 封装
│   └── qdrant_store.py                  # Qdrant upsert / delete / collection初始化
├── storage/
│   └── raw_snapshot.py                   # 本地文件夹快照读写
├── services/
│   ├── fetcher_service.py                 # 消费 rag.url.ingest
│   ├── extractor_service.py               # 消费 rag.content.fetched
│   └── embedder_service.py                # 消费 rag.chunk.ready
├── dlq/
│   └── retry_consumer.py                   # 统一消费3个 *.failed topic，退避重试
└── docker-compose.yml                        # 本地开发：Postgres + Kafka(KRaft模式) + Qdrant
```

---

## 7. 可观测性建议

- 每个 Service 在处理开始/结束时更新 `url_state.status`，可直接用 SQL 查询卡在哪个阶段的 URL 数量，作为最基础的监控手段。
- `processing_failures` 表按 `stage` 分组统计失败率，定期人工检查 `extract` 阶段失败（往往意味着某类博客站点的 HTML 结构导致提取规则失效，需要针对性调整）。
- 关键指标：hash 命中跳过率（衡量重抓是否有意义）、平均 chunk 数/URL、Gemini API 失败率与延迟。

---

## 8. 与个人知识库场景匹配的取舍说明

- Kafka 引入虽然对个人项目略"重"，但优势在于**阶段解耦、失败自动隔离、后续可平滑扩展**（比如未来加一个"标签打分"消费者订阅 `rag.chunk.ready` 而不影响主链路）；本地开发用单机 Kafka（KRaft 模式，无需 Zookeeper）即可，运维成本可控。
- Qdrant 仍建议本地持久化模式（`path=`），不需要单独起 Server，除非后续要跨设备访问知识库。
- LangChain 主要用于**分块**和**Gemini 调用的标准化封装**，向量写入不用 LangChain 的 VectorStore 抽象，以保留对 point_id/payload 的完全控制（这是实现幂等增量更新的关键）。
