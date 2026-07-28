"""向量检索(Qdrant, 见 docs/rag_online_pipeline.md §4.1)。

封装: query embedding(RETRIEVAL_QUERY) → Qdrant query_points → 返回 chunk 列表。
"""
from __future__ import annotations

from typing import Optional

from ..embeddings import QueryEmbedder
from ..qdrant_client import QdrantReader


class VectorSearch:
    def __init__(self, embedder: QueryEmbedder, reader: QdrantReader, limit: int = 20):
        self._embedder = embedder
        self._reader = reader
        self._limit = limit

    def search(self, query: str, filters: Optional[dict] = None) -> list[dict]:
        """返回 chunk 列表(按 score 降序), 每个含 point_id/text/url/title/chunk_index/score。"""
        vector = self._embedder.embed_query(query)
        return self._reader.query_vector(vector, filters=filters, limit=self._limit)
