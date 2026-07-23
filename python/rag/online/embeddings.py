"""Dense（Gemini，复用 rag.embed）+ Sparse（fastembed）向量化，支撑 Hybrid 检索。

- 稠密：直接复用 rag/embed.embed，保留 RETRIEVAL_QUERY / RETRIEVAL_DOCUMENT 区分，
  这是召回质量的关键（查询与文档向量空间对齐）。
- 稀疏：fastembed 的 SparseTextEmbedding（splade），与稠密互补，补向量召回不到的
  精确词（库名、报错串、API 名）。模型名可在 config.SPARSE_MODEL 覆盖。
"""
from rag.embed import embed as _gemini_embed
from rag.online.config import SPARSE_MODEL

_sparse = None


def embed_query_dense(text: str) -> list:
    """查询稠密向量（RETRIEVAL_QUERY），与入库向量空间对齐。"""
    if not text or not text.strip():
        raise ValueError("空查询无法向量化")
    return _gemini_embed([text], task_type="RETRIEVAL_QUERY")[0]


def _sparse_model():
    global _sparse
    if _sparse is None:
        from fastembed import SparseTextEmbedding

        _sparse = SparseTextEmbedding(model_name=SPARSE_MODEL)
    return _sparse


def _to_list(arr):
    try:
        return arr.tolist()
    except Exception:
        return list(arr)


def embed_sparse_query(text: str):
    """查询稀疏向量（fastembed splade），返回 qdrant SparseVector。"""
    from qdrant_client import models

    se = _sparse_model().query_embed(text)
    return models.SparseVector(indices=_to_list(se.indices), values=_to_list(se.values))


def embed_sparse_docs(texts: list):
    """批量文档稀疏向量（backfill 用）。"""
    from qdrant_client import models

    out = []
    for se in _sparse_model().embed(texts):
        out.append(
            models.SparseVector(indices=_to_list(se.indices), values=_to_list(se.values))
        )
    return out
