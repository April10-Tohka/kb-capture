"""Phase 8 检索门面（LangChain 模块化重写后的统一入口）。

- ask(query, top_k)：检索 + 答案合成，返回 {answer, citations}。
  现委托 rag.online.pipeline.RAGPipeline，内部实现：
    Hybrid 检索(dense+sparse) + Cross-encoder 重排(bge-reranker-v2-m3) + 意图 Router(A/B/C)。
  ask 的签名与返回结构保持兼容，worker_rag 无需改动。

- retrieve(query, top_k, chunk_types)：暴露底层检索（不含生成），供调试 / 离线评估。

PG 仍是权威源（命中点反查 notes 表补全 title/source_url/tags 的逻辑迁移到
online 包内）；Qdrant 仍是向量派生副本（只读，稀疏向量由 backfill 脚本补加）。

注意：答案合成不再直接 import worker.stages.b_generate（其依赖在部分 Python
版本 import 即崩）；改为 online/generator（优先 LangChain，缺失时回退 google.genai）。
"""
from rag.online.pipeline import RAGPipeline

_pipeline = None


def _get_pipeline() -> RAGPipeline:
    global _pipeline
    if _pipeline is None:
        _pipeline = RAGPipeline()
    return _pipeline


def ask(query: str, top_k: int = 5) -> dict:
    """检索 + 答案合成，返回 {answer, citations}（兼容 worker_rag）。"""
    return _get_pipeline().run(query, top_k=top_k)


def retrieve(query: str, top_k: int = 5, chunk_types: list | None = None) -> list:
    """暴露底层检索（不含生成）；候选窗口取 top_k 的 4 倍供重排。

    直接走模块化链路：vectorize → hybrid_retriever → reranker，返回命中结构列表。
    """
    from rag.online.hybrid_retriever import hybrid_retrieve
    from rag.online.reranker import Reranker
    from rag.online.vectorize import vectorize_query

    vectors = vectorize_query(query)
    candidates = hybrid_retrieve(vectors, candidate_window=top_k * 4, chunk_types=chunk_types)
    docs = Reranker(top_k=top_k).rerank(query, candidates)
    return [Reranker.doc_to_hit(d) for d in docs]
