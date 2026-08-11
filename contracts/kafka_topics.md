# Kafka Topic 契约（Go ↔ Python 唯一真相源）

> 本文件是 `feishu-gateway`（Go）与 `rag_pipeline`（Python）之间 Kafka 消息契约的**唯一真相源**。
> 任何一方修改 topic schema 必须同步修改本文件，并通过 PR review。
>
> 关联文档：
> - Go 侧：`docs/feishu_rag_gateway_design.md`（网关设计，本文档 §1 的生产者）
> - Python 侧：`docs/rag_offline_pipeline_qdrant.md`（RAG 离线管道，本文档 §2-§7 的生产/消费方）

## 设计原则

- **所有 topic 以 `url`（归一化后的 URL）作为消息 Key**，保证同一 URL 的所有消息落在同一分区，消费顺序有序，避免并发处理同一 URL 产生竞态。
- **至少一次 + 幂等**：消费端手动提交 offset；Go 侧 outbox 保证投递，Python 侧用 PostgreSQL upsert + Qdrant 确定性 `point_id` 做幂等，共同实现"精确一次效果"。
- **Go 与 Python 除 Kafka 外无任何直接耦合**：不共享数据库表、不共享代码包。Go 用 `gateway` schema，Python 用 `rag` schema / `public`，即便同库也隔离。

## Topic 列表

| Topic | Producer → Consumer | Key | Value 要点 |
| --- | --- | --- | --- |
| `rag.url.ingest` | feishu-gateway（Go）→ Fetcher（Python） | `url` | `{url, priority, enqueue_time, source}` |
| `rag.content.fetched` | Fetcher → Extractor | `url` | `{url, raw_html_path, fetch_time, http_status, final_url, fetch_method}` |
| `rag.fetch.failed` | Fetcher → DLQ 消费者 | `url` | `{url, error_type, error_message, retry_count}` |
| `rag.article.ready` | Extractor → ArticleService | `url` | `{url, markdown, title, author, lang, published_time, content_hash, raw_html_path, fetch_time, http_status, final_url, fetch_method}` |
| `rag.article.failed` | ArticleService → DLQ 消费者 | `url` | `{url, error_type, error_message, retry_count}` |
| `rag.chunk.ready` | ArticleService → Embedder | `url` | `{url, content_hash, chunks: [...]}`（chunk 含 text + metadata） |
| `rag.extract.failed` | Extractor → DLQ 消费者 | `url` | `{url, error_type, error_message, retry_count}` |
| `rag.embed.failed` | Embedder → DLQ 消费者 | `url` | `{url, error_type, error_message, retry_count}` |
| `rag.url.completed` | Embedder →（可选下游订阅方） | `url` | `{url, chunk_count, content_hash, completed_time}` |
| `rag.query.request` | feishu-gateway（Go）→ rag_online（Python） | `message_id` | `{message_id, chat_id, question, ask_time}` |
| `rag.query.response` | rag_online → feishu-gateway | `message_id` | `{message_id, status, answer, citations, intent, latency_ms}` |
| `rag.query.log` | rag_online → logging_consumer | `message_id` | `{id, message_id, chat_id, raw_query, rewritten_query, intent, retrieved_point_ids, reranked_point_ids, answer, status, latency_ms}` |

## 各 Topic 详细 Schema

### 1. `rag.url.ingest`（Go 生产 / Python 消费）

Go 侧（feishu-gateway）作为生产者。Python 侧真正消费的字段是 `{url, priority, enqueue_time}`（保持与 `rag_offline_pipeline_qdrant.md` 一致，不改动）；`source` 是 Go 侧多带的溯源信息，**Python 侧可完全忽略**，但对排查"这个 URL 是谁在什么时间从哪个群丢进来的"有价值。

```jsonc
// key = 归一化后的 url
{
  "url": "https://example.com/post/123",
  "priority": 5,                       // 默认 5，预留字段，暂不做差异化调度
  "enqueue_time": "2026-07-27T10:00:00Z", // UTC ISO 8601
  "source": {                          // Python 侧可忽略，仅溯源
    "channel": "feishu",
    "chat_id": "oc_xxx",
    "message_id": "om_xxx",
    "sender_open_id": "ou_xxx"
  }
}
```

**职责边界**：Go 侧发送时 `url` 字段就是 Python 侧要的最终 URL（Go 已完成归一化/去重）。Python 拿到后不再二次归一化，只做内容级去重（hash 比对）。

### 2. `rag.content.fetched`

Fetcher 抓取 HTML 落盘后产出，Extractor 消费。

```jsonc
{ "url": "...", "raw_html_path": "data/raw/abc123.html",
  "fetch_time": "2026-07-27T10:00:05Z", "http_status": 200 }
```

### 3 / 5 / 6. `rag.fetch.failed` / `rag.extract.failed` / `rag.embed.failed`

各阶段失败统一格式，DLQ 消费者做指数退避重试（重新 produce 回原 topic），超过最大重试次数写入 `rag.processing_failures` 表停止重试。

为支持 DLQ 无状态重投（重投需还原原始消息体），Python 实现在此基础 schema 上扩展两个字段：`origin_topic`（原始 topic 名）与 `origin_value`（原始消息体）。重试计数通过原消息体里的内部字段 `_retry_count` 在重投链上递增传递（服务侧忽略该字段）。

```jsonc
{ "url": "...", "error_type": "timeout", "error_message": "...", "retry_count": 2,
  "origin_topic": "rag.url.ingest", "origin_value": { /* 原始消息体 */ } }
```

### 4. `rag.chunk.ready`

Extractor 分块后产出，Embedder 消费。chunk 数组每个元素含 `text` + `metadata`（含 `point_id`，由 Extractor 用 `uuid5(NAMESPACE, f"{url}#{chunk_index}")` 生成），不含 embedding。

```jsonc
{ "url": "...", "content_hash": "sha256...",
  "chunks": [ { "point_id": "uuid", "text": "...", "section_path": "...", "chunk_index": 0, "token_count": 480 } ] }
```

### 7. `rag.url.completed`

Embedder 写入 Qdrant 并更新 `url_state` 后产出，供可选下游订阅（如通知、索引刷新）。

```jsonc
{ "url": "...", "chunk_count": 12, "content_hash": "sha256...", "completed_time": "2026-07-27T10:01:00Z" }
```

## Topic 创建

由 `deploy/kafka/init-topics.sh` 显式创建（`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`），`--partitions 3 --replication-factor 1`（单机）。修改 topic 名须同步：本文件 + `feishu-gateway/internal/kafkaio/topics.go` + Python 侧 `rag_pipeline/kafka_io/topics.py`。

## 已知限制 / 后续扩展

- `priority` 字段目前 Go 侧固定写死默认值 5；后续要做差异化调度（如"群管理员发的链接优先"）只需改 Go 侧赋值逻辑，Python schema 不变。
- 短链接不在 Go 侧展开，留给 Python Fetcher 跟随 HTTP 3xx 自然覆盖。
