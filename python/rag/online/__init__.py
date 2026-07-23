"""RAG 在线阶段模块化包（LangChain 重写）。

公开入口：
- RAGPipeline：检索 + 生成编排（Hybrid 检索 + Cross-encoder 重排 + 意图 Router）。
- ask(query, top_k=5)：兼容旧调用方（worker_rag）的薄封装，委托 RAGPipeline.run。
"""
from rag.online.pipeline import RAGPipeline

__all__ = ["RAGPipeline"]
