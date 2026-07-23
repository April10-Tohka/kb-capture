"""一次性脚本：给 kb_notes 现有点补 sparse 向量，解锁 Hybrid 检索。

为什么需要：在线阶段用 Hybrid(dense+sparse)，但离线 f_rag.py 本期不动，
现有集合只有稠密向量。本脚本**仅动 Qdrant**（不动 f_rag.py / PG）：
  1) 给集合加 sparse 向量配置（text-sparse）
  2) scroll 所有点（含稠密向量 + payload）
  3) 用 fastembed splade 补算 sparse，re-upsert（保留稠密 + payload）

用法：
    python scripts/backfill_sparse.py
（脚本自动把 kb-capture/python 加入 sys.path）
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # kb-capture/python

from qdrant_client import models

from common.config import QDRANT_HOST, QDRANT_PORT, QDRANT_TIMEOUT
from rag.online.config import COLLECTION, DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME
from rag.online.embeddings import embed_sparse_docs
from rag.online.vectorstore import client, ensure_sparse_config


def main() -> None:
    changed = ensure_sparse_config()
    print(f"稀疏向量配置变更: {changed}")

    qc = client()
    total = 0
    offset = None
    BATCH = 100
    while True:
        points, offset = qc.scroll(
            COLLECTION,
            with_payload=True,
            with_vectors=True,
            limit=BATCH,
            offset=offset,
        )
        if not points:
            break
        texts = [(p.payload or {}).get("content") or "" for p in points]
        sparse_list = embed_sparse_docs(texts)

        new_points = []
        for p, sp in zip(points, sparse_list):
            dense = p.vector
            # 兼容：默认（未命名）向量可能是 list；若已是 dict 则取默认名
            if isinstance(dense, dict):
                dense_vec = dense.get(DENSE_VECTOR_NAME, dense.get(""))
            else:
                dense_vec = dense
            new_points.append(
                models.PointStruct(
                    id=p.id,
                    vector={DENSE_VECTOR_NAME: dense_vec, SPARSE_VECTOR_NAME: sp},
                    payload=p.payload,
                )
            )
        qc.upsert(COLLECTION, new_points)
        total += len(new_points)
        print(f"已补 sparse: {total} 点")
        if offset is None:
            break

    print(f"✅ backfill 完成，共 {total} 点（集合 {COLLECTION}）")


if __name__ == "__main__":
    main()
