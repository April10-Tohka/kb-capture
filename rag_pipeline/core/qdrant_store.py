"""Qdrant 存储(见 docs §5.3 / §5.4): 直接用 qdrant_client, 不走 LangChain VectorStore。

确定性 point_id(uuid5, 由 chunk 生成)实现幂等覆盖; payload 索引(url/lang/published_time)
供后续 filter 检索。支持服务模式(QDRANT_URL)或本地 path 模式。懒导入。
"""
from __future__ import annotations

import logging
from typing import Optional
from uuid import UUID

logger = logging.getLogger(__name__)


class QdrantStore:
    def __init__(
        self, collection: str, dim: int,
        url: Optional[str] = None, path: Optional[str] = None,
    ):
        self._collection = collection
        self._dim = dim
        self._url = url
        self._path = path
        self._client = None

    def _ensure(self):
        if self._client is None:
            from qdrant_client import QdrantClient
            from qdrant_client.models import Distance, VectorParams

            if self._url:
                self._client = QdrantClient(url=self._url)
            else:
                self._client = QdrantClient(path=self._path or "./data/qdrant")
            self._ensure_collection()
        return self._client

    def _ensure_collection(self):
        from qdrant_client.models import Distance, PayloadSchemaType, VectorParams

        cols = [c.name for c in self._client.get_collections().collections]
        if self._collection not in cols:
            self._client.create_collection(
                self._collection,
                vectors_config=VectorParams(size=self._dim, distance=Distance.COSINE),
            )
            for field, schema in (
                ("url", PayloadSchemaType.KEYWORD),
                ("lang", PayloadSchemaType.KEYWORD),
                ("published_time", PayloadSchemaType.DATETIME),
            ):
                try:
                    self._client.create_payload_index(self._collection, field, schema)
                except Exception:  # noqa: BLE001
                    logger.debug("payload index exists", extra={"field": field})
            logger.info("qdrant collection created", extra={"collection": self._collection, "dim": self._dim})

    def upsert(self, points: list[dict]) -> None:
        """points: [{point_id(str), vector(list[float]), payload(dict)}, ...]"""
        from qdrant_client.models import PointStruct

        client = self._ensure()
        ps = [
            PointStruct(id=p["point_id"], vector=p["vector"], payload=p.get("payload"))
            for p in points
        ]
        client.upsert(collection_name=self._collection, points=ps)

    def delete(self, point_ids: list[str]) -> None:
        if not point_ids:
            return
        client = self._ensure()
        client.delete(collection_name=self._collection, points_selector=point_ids)
