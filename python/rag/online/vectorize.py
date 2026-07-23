"""查询向量化（在线检索链路的第一步，单一职责）。

把用户问题转成 QueryVectors（dense + 可选 sparse）：
- 稠密：复用 rag/embed.embed，保留 RETRIEVAL_QUERY 与入库向量空间对齐（召回质量关键）。
- 稀疏：fastembed splade，与稠密互补，补向量召回不到的精确词（库名/报错串/API 名）。
  稀疏失败自动降级为仅稠密，不影响主流程。

本模块只负责「向量化」，不碰 Qdrant 检索（见 hybrid_retriever）与重排（见 reranker），
便于单独替换 embedding 方案或在其上做缓存（高内聚、低耦合）。
"""
from dataclasses import dataclass
from typing import Optional

from rag.online.embeddings import embed_query_dense, embed_sparse_query


@dataclass
class QueryVectors:
    """一次查询的向量表示。sparse 可能为 None（稀疏未就绪/失败）。"""

    dense: list
    sparse: Optional[object] = None


def vectorize_query(text: str) -> QueryVectors:
    """将查询文本向量化，返回 dense + sparse（sparse 缺失则为 None）。"""
    dense = embed_query_dense(text)
    try:
        sparse = embed_sparse_query(text)
    except Exception as e:
        print(f"⚠️ 稀疏向量化失败，仅用稠密: {e}")
        sparse = None
    return QueryVectors(dense=dense, sparse=sparse)
