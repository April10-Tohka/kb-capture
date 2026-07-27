"""节点 8 — 入库 Qdrant（稠密 + 稀疏双向量，Hybrid 检索就绪）+ 写 chunks 表。

替代原 f_rag 的后半段，关键升级：
- 集合 `kb_notes` 同时具备稠密（默认未命名向量）与稀疏（text-sparse）配置；
- 每个分块 upsert 带 sparse（named vector），online Hybrid 检索才能双路生效；
- 按 note_id 删旧点（幂等），避免分块数减少时残留孤儿点；
- chunks 表整篇 DELETE 后 INSERT（qdrant_id 唯一索引兜底并发）。

PG 仍是权威源；Qdrant 是向量派生副本。失败抛异常由调用方兜底（置 rag_status=failed）。
"""
import uuid

from qdrant_client import QdrantClient, models

from common.config import QDRANT_HOST, QDRANT_PORT, QDRANT_TIMEOUT
from common.db import SessionLocal
from common.repo_notes import get_note_for_rag, replace_chunks, set_rag_status
from rag.offline.chunker import build_chunks
from rag.offline.config import COLLECTION, DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME
from rag.offline.embedder import embed_chunks
from rag.offline.metadata import enrich_metadata

# 确定性命名空间：同一 (note_id, chunk_index) → 同一 point id（幂等关键）
_NS = uuid.uuid5(uuid.NAMESPACE_URL, "kb-capture-chunk")

_qdrant = None


def _qdrant_client() -> QdrantClient:
    global _qdrant
    if _qdrant is None:
        _qdrant = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT, timeout=QDRANT_TIMEOUT)
    return _qdrant


def ensure_collection(dim: int) -> None:
    """确保集合存在且同时具备稠密（默认）+ 稀疏（text-sparse）配置。"""
    qc = _qdrant_client()
    exists = qc.collection_exists(COLLECTION)
    if not exists:
        qc.create_collection(
            COLLECTION,
            vectors_config=models.VectorParams(size=dim, distance=models.Distance.COSINE),
            sparse_vectors_config={SPARSE_VECTOR_NAME: models.SparseVectorParams()},
        )
        return

    info = qc.get_collection(COLLECTION)
    # 稠密维度若不符则重建（极少发生）
    cur = info.config.params.vectors
    if isinstance(cur, models.VectorParams) and cur.size != dim:
        qc.delete_collection(COLLECTION)
        qc.create_collection(
            COLLECTION,
            vectors_config=models.VectorParams(size=dim, distance=models.Distance.COSINE),
            sparse_vectors_config={SPARSE_VECTOR_NAME: models.SparseVectorParams()},
        )
        return
    # 稀疏配置缺失则补（兼容旧库：只建了稠密）
    existing = info.config.params.sparse_vectors_config or {}
    if SPARSE_VECTOR_NAME not in existing:
        qc.update_collection(
            COLLECTION,
            sparse_vectors_config={SPARSE_VECTOR_NAME: models.SparseVectorParams()},
        )


def _upsert(note: dict, chunks: list, dim: int) -> None:
    qc = _qdrant_client()
    ensure_collection(dim)

    note_id = str(note["id"])
    task_id = str(note["task_id"])

    # 删旧点（按 note_id 过滤），避免分块数减少时残留孤儿
    qc.delete(
        COLLECTION,
        models.Filter(
            must=[
                models.FieldCondition(
                    key="note_id", match=models.MatchValue(value=note_id)
                )
            ]
        ),
    )

    points = []
    for c in chunks:
        # 确定性 point id（幂等覆盖）
        qdrant_id = str(uuid.uuid5(_NS, f"{note_id}:{c['chunk_index']}"))
        c["qdrant_id"] = qdrant_id

        # 向量：默认稠密 + named 稀疏（sparse 缺失则降级为单稠密）
        if c.get("sparse") is not None:
            vectors = {DENSE_VECTOR_NAME: c["vector"], SPARSE_VECTOR_NAME: c["sparse"]}
        else:
            vectors = c["vector"]

        meta = c.get("metadata", {})
        points.append(
            models.PointStruct(
                id=qdrant_id,
                vector=vectors,
                payload={
                    "note_id": note_id,
                    "task_id": task_id,
                    "title": note.get("title"),
                    "source_url": note.get("source_url"),
                    "chunk_type": c["chunk_type"],
                    "heading": c.get("heading", ""),
                    "content": c["content"],
                    "tags": meta.get("tags", []) or note.get("tags") or [],
                    "keywords": meta.get("keywords", []),
                },
            )
        )
    qc.upsert(COLLECTION, points)


def index_note(task_id) -> int:
    """对一篇笔记做切片 + 元数据增强 + 向量化 + 落库，返回分块数。

    失败抛异常（由 pipeline 兜底置 rag_status=failed）。无内容可切则直接置 success。
    """
    with SessionLocal() as session:
        note = get_note_for_rag(session, task_id)
        if note is None:
            raise RuntimeError("notes 不存在，无法做 RAG 向量化。")

        chunks = build_chunks(note)
        chunks = enrich_metadata(chunks, note)
        if not chunks:
            set_rag_status(session, task_id, "success")
            session.commit()
            print(f"⚠️ 笔记无内容可切片 task({task_id})，跳过 RAG")
            return 0

        chunks = embed_chunks(chunks)
        dim = len(chunks[0]["vector"])

        # 先写 Qdrant（派生副本），再写 PG（权威源 + 状态）
        _upsert(note, chunks, dim)
        replace_chunks(session, note["id"], chunks)
        set_rag_status(session, task_id, "success")
        session.commit()

    print(
        f"✅ RAG 向量化完成 task({task_id}): {len(chunks)} 分块 → "
        f"Qdrant({COLLECTION}, dense+sparse)"
    )
    return len(chunks)
