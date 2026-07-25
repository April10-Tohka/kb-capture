"""Hybrid 检索（稠密 ⊕ 稀疏 RRF 融合，单一职责）。

输入：QueryVectors（dense + 可选 sparse）；输出：融合后的候选 Document 列表（重排前）。
融合算法与 Qdrant 调用封装在 vectorstore.hybrid_search（RRF），稀疏未就绪时自动退化纯稠密。

本模块只负责「检索」这一环节，不含向量化（见 vectorize）与重排（见 reranker），
返回的候选交给 reranker 做精排，保证各 part 职责单一、可独立替换。
"""
from langchain_core.documents import Document

from rag.online.vectorstore import hybrid_search
from rag.online.vectorize import QueryVectors


def hybrid_retrieve(vectors: QueryVectors, candidate_window: int, chunk_types: list = None) -> list:
    """对查询向量做 Hybrid 融合检索，返回候选 Document（payload 元数据带入 metadata）。

    Args:
        vectors: vectorize.vectorize_query 的输出（dense + 可选 sparse）。
        candidate_window: 重排前的候选池大小，由意图 Router 决定。
        chunk_types: 可选按 chunk_type 过滤。
    """
    points = hybrid_search(
        vectors.dense, vectors.sparse, candidate_window, chunk_types=chunk_types
    )
    docs = []
    for p in points:
        pl = p.payload or {}
        md = dict(pl)
        md["score"] = getattr(p, "score", None)
        docs.append(Document(page_content=pl.get("content", ""), metadata=md))
    return docs
