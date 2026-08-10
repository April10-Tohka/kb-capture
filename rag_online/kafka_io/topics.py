"""Kafka topic 常量(与 contracts/kafka_topics.md 唯一真相源对齐)。"""
from typing import Final

# Go 网关 → Python rag_online(问题)
RAG_QUERY_REQUEST: Final[str] = "rag.query.request"
# Python rag_online → Go 网关(答案)
RAG_QUERY_RESPONSE: Final[str] = "rag.query.response"
# Python rag_online → logging_consumer(异步日志, fire-and-forget)
RAG_QUERY_LOG: Final[str] = "rag.query.log"
# 离线 → 在线 ES 增量同步(消费, 非 rag_online 产出)
RAG_URL_COMPLETED: Final[str] = "rag.url.completed"
