"""Qdrant 客户端与 Hybrid 检索（稠密 ⊕ 稀疏 RRF 融合）。

重要约束：现有 kb_notes 集合初始化时只有稠密向量。稀疏向量配置由
scripts/backfill_sparse.py 一次性补加。若稀疏配置尚未就绪，hybrid_search 自动
退化为纯稠密检索，保证「上线即可用」，待 backfill 跑过即自动双路生效。
"""
from common.config import QDRANT_HOST, QDRANT_PORT, QDRANT_TIMEOUT
from rag.online.config import COLLECTION, DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME

_client = None


def client():
    global _client
    if _client is None:
        from qdrant_client import QdrantClient

        _client = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT, timeout=QDRANT_TIMEOUT)
    return _client


def ensure_sparse_config() -> bool:
    """给集合加稀疏向量配置（幂等）。返回是否发生了变更。"""
    c = client()
    if not c.collection_exists(COLLECTION):
        raise RuntimeError(f"集合 {COLLECTION} 不存在，请先跑离线向量化（f_rag）。")
    info = c.get_collection(COLLECTION)
    existing = info.config.params.sparse_vectors_config or {}
    if SPARSE_VECTOR_NAME in existing:
        return False
    from qdrant_client import models

    c.update_collection(
        COLLECTION,
        sparse_vectors_config={SPARSE_VECTOR_NAME: models.SparseVectorParams()},
    )
    return True


def _chunk_type_filter(chunk_types):
    if not chunk_types:
        return None
    from qdrant_client import models

    return models.Filter(
        should=[
            models.FieldCondition(key="chunk_type", match=models.MatchValue(value=t))
            for t in chunk_types
        ]
    )


def hybrid_search(query_dense, query_sparse, candidate_window, chunk_types=None):
    """稠密 + 稀疏检索并 RRF 融合，返回按融合分降序的 point 列表。"""
    c = client()
    filt = _chunk_type_filter(chunk_types)

    dense_points = c.query_points(
        COLLECTION,
        query=query_dense,
        limit=candidate_window,
        query_filter=filt,
        with_payload=True,
        with_vectors=False,
    ).points

    sparse_points = []
    if query_sparse is not None:
        try:
            sparse_points = c.query_points(
                COLLECTION,
                query=query_sparse,
                using=SPARSE_VECTOR_NAME,
                limit=candidate_window,
                query_filter=filt,
                with_payload=True,
                with_vectors=False,
            ).points
        except Exception as e:  # 稀疏配置未就绪 → 退化为纯稠密
            print(f"⚠️ 稀疏检索失败，退化为纯稠密: {e}")
            sparse_points = []

    return _rrf(dense_points, sparse_points)


def _rrf(points_a, points_b, k: int = 60):
    """Reciprocal Rank Fusion：融合两路排序，缓解分数尺度不一致。"""
    fused = {}
    by_id = {}
    for rank, p in enumerate(points_a):
        fused[p.id] = fused.get(p.id, 0.0) + 1.0 / (k + rank + 1)
        by_id[p.id] = p
    for rank, p in enumerate(points_b):
        fused[p.id] = fused.get(p.id, 0.0) + 1.0 / (k + rank + 1)
        by_id[p.id] = p
    ranked = sorted(fused.keys(), key=lambda i: fused[i], reverse=True)
    return [by_id[i] for i in ranked]
