"""Kafka topic 常量(与 contracts/kafka_topics.md 唯一真相源对齐)。

所有 topic 以归一化 url 为消息 key, 保证同一 url 的消息落同一分区、消费有序。
禁止在业务代码里写魔法字符串, 统一从本模块导入。
"""
from typing import Final

# Go 网关(feishu-gateway)生产 → Fetcher 消费
RAG_URL_INGEST: Final[str] = "rag.url.ingest"

# Fetcher → Extractor
RAG_CONTENT_FETCHED: Final[str] = "rag.content.fetched"
# Fetcher → DLQ
RAG_FETCH_FAILED: Final[str] = "rag.fetch.failed"

# Extractor → ArticleService
RAG_ARTICLE_READY: Final[str] = "rag.article.ready"
# Extractor → DLQ
RAG_EXTRACT_FAILED: Final[str] = "rag.extract.failed"
# ArticleService → DLQ
RAG_ARTICLE_FAILED: Final[str] = "rag.article.failed"

# ArticleService → Embedder
RAG_CHUNK_READY: Final[str] = "rag.chunk.ready"

# Embedder → DLQ
RAG_EMBED_FAILED: Final[str] = "rag.embed.failed"
# Embedder → (可选下游)
RAG_URL_COMPLETED: Final[str] = "rag.url.completed"

# 阶段 → 失败 topic / 原始 topic 的映射(DLQ 重投用)
FAILED_TOPIC_OF: Final[dict[str, str]] = {
    RAG_URL_INGEST: RAG_FETCH_FAILED,
    RAG_CONTENT_FETCHED: RAG_EXTRACT_FAILED,
    RAG_ARTICLE_READY: RAG_ARTICLE_FAILED,
    RAG_CHUNK_READY: RAG_EMBED_FAILED,
}
# 失败 topic → 重投回的原始 topic(DLQ 退避后重新 produce)
ORIGIN_TOPIC_OF: Final[dict[str, str]] = {v: k for k, v in FAILED_TOPIC_OF.items()}
ALL_FAILED_TOPICS: Final[tuple[str, ...]] = (
    RAG_FETCH_FAILED, RAG_EXTRACT_FAILED, RAG_ARTICLE_FAILED, RAG_EMBED_FAILED,
)
