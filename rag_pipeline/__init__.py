"""rag_pipeline — RAG 离线管道(Python 侧)。

按 docs/rag_offline_pipeline_qdrant.md 实现: 3 个 Kafka 消费服务(Fetcher/Extractor/Embedder)
+ DLQ 重试, 阶段间用 Kafka topic 解耦, 状态落 PostgreSQL(rag schema), 向量入 Qdrant。
与 Go 网关(feishu-gateway)除 Kafka(rag.url.ingest 等)外无任何直接耦合。
"""
