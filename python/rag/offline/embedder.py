"""节点 7 — 向量化（稠密 + 稀疏，对齐 online Hybrid 检索）。

- 稠密：rag.common.embeddings.doc_embedder()（LangChain GoogleGenerativeAIEmbeddings，
  task_type=RETRIEVAL_DOCUMENT）——替代原 f_rag 的裸 google-genai embedding。
- 稀疏：fastembed SparseTextEmbedding（splade），写 named vector `text-sparse`——
  补齐 online 检索缺的那一路（旧 f_rag 只写稠密，导致 Hybrid 对新数据退化）。

返回的每个 chunk 增补：vector（稠密 list）/ sparse（qdrant SparseVector）。
"""
from qdrant_client import models

from rag.common.embeddings import doc_embedder
from rag.offline.config import SPARSE_MODEL

_sparse = None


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


def embed_chunks(chunks: list) -> list:
    """给 chunk 列表补 dense + sparse 向量。空列表直接返 []。"""
    if not chunks:
        return chunks

    texts = [c["embed_text"] for c in chunks]

    # 稠密
    dense_vectors = doc_embedder().embed_documents(texts)

    # 稀疏（与稠密互补，补向量召回不到的精确词：库名/报错串/API 名）
    sparse_vectors = []
    try:
        for se in _sparse_model().embed(texts):
            sparse_vectors.append(
                models.SparseVector(
                    indices=_to_list(se.indices),
                    values=_to_list(se.values),
                )
            )
    except Exception as e:
        # 稀疏失败不阻断主流程：降级为仅稠密（online 检索侧也会自动退化）
        print(f"⚠️ 稀疏向量化失败，仅用稠密: {e}")
        sparse_vectors = [None] * len(texts)

    for c, dv, sv in zip(chunks, dense_vectors, sparse_vectors):
        c["vector"] = dv
        c["sparse"] = sv
    return chunks
