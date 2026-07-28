"""Elasticsearch 客户端封装(见 docs/rag_online_pipeline.md §8)。

ES index `tech_blog_kb` 文档结构: _id=point_id, fields={url, title, section_path, text, lang, published_time}。
index 由在线侧自己建与维护(全量同步 + 增量同步), 不改离线代码。
懒导入 elasticsearch。
"""
from __future__ import annotations

import logging
from typing import Optional

logger = logging.getLogger(__name__)


# ES index mapping(首次建索引用)
INDEX_MAPPING = {
    "mappings": {
        "properties": {
            "url": {"type": "keyword"},
            "title": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
            "section_path": {"type": "text"},
            "text": {"type": "text"},
            "lang": {"type": "keyword"},
            "published_time": {"type": "date"},
        }
    }
}


class ESClient:
    def __init__(self, host: str, index: str):
        self._host = host
        self._index = index
        self._es = None

    def _ensure(self):
        if self._es is None:
            from elasticsearch import Elasticsearch

            self._es = Elasticsearch(self._host)
            self._ensure_index()
            logger.info("es client ready", extra={"host": self._host, "index": self._index})
        return self._es

    def _ensure_index(self) -> None:
        """index 不存在则建(幂等)。"""
        if not self._es.indices.exists(index=self._index):
            self._es.indices.create(index=self._index, **INDEX_MAPPING)
            logger.info("es index created", extra={"index": self._index})

    def bulk_index(self, docs: list[dict]) -> None:
        """批量 upsert, docs: [{point_id, url, title, section_path, text, lang, published_time}]。"""
        es = self._ensure()
        actions = []
        for d in docs:
            pid = d["point_id"]
            actions.append({"index": {"_index": self._index, "_id": pid}})
            actions.append({
                "url": d.get("url", ""),
                "title": d.get("title"),
                "section_path": d.get("section_path"),
                "text": d.get("text", ""),
                "lang": d.get("lang"),
                "published_time": d.get("published_time"),
            })
        if actions:
            es.bulk(operations=actions)

    def search(self, body: dict) -> dict:
        es = self._ensure()
        return es.search(index=self._index, body=body)

    def get_ids_by_url(self, url: str, size: int = 500) -> list[str]:
        """查 ES 里该 url 的所有文档 _id(增量同步算 stale diff 用, §8.2)。"""
        es = self._ensure()
        res = es.search(index=self._index, query={"term": {"url": url}}, size=size, _source=False)
        return [h["_id"] for h in res["hits"]["hits"]]

    def bulk_delete(self, ids: list[str]) -> None:
        if not ids:
            return
        es = self._ensure()
        actions = [{"delete": {"_index": self._index, "_id": i}} for i in ids]
        es.bulk(operations=actions)
