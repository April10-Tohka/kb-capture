"""rag_online — RAG 在线阶段(Python 侧)。

按 docs/rag_online_pipeline.md 实现: 飞书 @机器人提问 → Kafka rag.query.request →
Python 消费执行 意图识别 → hybrid 检索(Qdrant+ES) → rerank → 生成 → rag.query.response。
与 rag_pipeline(离线)代码完全独立, 不互相 import; 共享仅数据层(Qdrant collection/PG/Kafka)。
"""
