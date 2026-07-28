"""Qdrant 只读客户端(见 docs/rag_online_pipeline.md §4.1)。

在线阶段独立实现, 不复用离线 rag_pipeline/core/qdrant_store.py。
只读: 查询 collection, 不创建/不写入(由离线 Embedder 建并写入)。
服务模式(QDRANT_URL)优先, 否则本地 path 模式。懒导入 qdrant_client。
"""
from __future__ import annotations

import logging
from typing import Optional

logger = logging.getLogger(__name__)


class QdrantReader:
    def __init__(self, collection: str, url: Optional[str] = None, path: Optional[str] = None):
        self._collection = collection
        self._url = url
        self._path = path
        self._client = None

    def _ensure(self):
        if self._client is None:
            from qdrant_client import QdrantClient

            if self._url:
                self._client = QdrantClient(url=self._url)
            else:
                self._client = QdrantClient(path=self._path or "./data/qdrant")
            logger.info("qdrant reader ready", extra={"collection": self._collection,
                                                       "mode": "server" if self._url else "local"})
        return self._client

    def query_vector(self, vector: list[float], filters: Optional[dict] = None, limit: int = 20) -> list[dict]:
        """向量检索, 返回 [{point_id, text, url, title, chunk_index, section_path, ...payload}]。"""
        from qdrant_client.models import FieldCondition, Filter, MatchValue

        qfilter = None
        if filters:
            conditions = []
            for key, val in filters.items():
                if val is not None and key in ("lang", "url"):
                    conditions.append(FieldCondition(key=key, match=MatchValue(value=val)))
            if conditions:
                qfilter = Filter(must=conditions)

        client = self._ensure()
        res = client.query_points(
            collection_name=self._collection,
            query=vector,
            query_filter=qfilter,
            limit=limit,
            with_payload=True,
        )
        hits = []
        for p in res.points:
            payload = p.payload or {}
            hits.append({
                "point_id": str(p.id),
                "text": payload.get("text", ""),
                "url": payload.get("url", ""),
                "title": payload.get("title"),
                "chunk_index": payload.get("chunk_index"),
                "section_path": payload.get("section_path"),
                "lang": payload.get("lang"),
                "published_time": payload.get("published_time"),
                "score": p.score,
            })
        return hits

    def scroll_by_url(self, url: str, limit: int = 500) -> list[dict]:
        """按 url 拉该 URL 的所有 chunk(ES 索引同步用, §8.2)。"""
        from qdrant_client.models import FieldCondition, Filter, MatchValue, ScrollRequest

        client = self._ensure()
        flt = Filter(must=[FieldCondition(key="url", match=MatchValue(value=url))])
        all_points = []
        offset = None
        while True:
            points, offset = client.scroll(
                collection_name=self._collection,
                scroll_filter=flt,
                limit=limit,
                offset=offset,
                with_payload=True,
            )
            for p in points:
                payload = p.payload or {}
                all_points.append({
                    "point_id": str(p.id),
                    "text": payload.get("text", ""),
                    "url": payload.get("url", ""),
                    "title": payload.get("title"),
                    "chunk_index": payload.get("chunk_index"),
                    "section_path": payload.get("section_path"),
                    "lang": payload.get("lang"),
                    "published_time": payload.get("published_time"),
                })
            if not offset:
                break
        return all_points
