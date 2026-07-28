"""Elasticsearch BM25 关键词检索(见 docs/rag_online_pipeline.md §4.2)。

ES index 由在线侧 index_sync 自己维护(§8), 文档 _id = Qdrant point_id。
"""
from __future__ import annotations

import logging
from typing import Optional

logger = logging.getLogger(__name__)


class KeywordSearch:
    def __init__(self, es_client, index: str, limit: int = 20):
        self._es = es_client
        self._index = index
        self._limit = limit

    def search(self, query: str, filters: Optional[dict] = None) -> list[dict]:
        """BM25 检索, 返回 chunk 列表(按 _score 降序), 每个含 point_id/text/url/title/chunk_index。"""
        must = [{"match": {"text": query}}]
        filter_clauses = _build_es_filter(filters)
        body = {
            "query": {"bool": {"must": must, "filter": filter_clauses}},
            "size": self._limit,
        }
        res = self._es.search(index=self._index, body=body)
        hits = []
        for h in res["hits"]["hits"]:
            src = h["_source"] or {}
            hits.append({
                "point_id": h["_id"],
                "text": src.get("text", ""),
                "url": src.get("url", ""),
                "title": src.get("title"),
                "chunk_index": src.get("chunk_index"),
                "section_path": src.get("section_path"),
                "lang": src.get("lang"),
                "published_time": src.get("published_time"),
                "score": h.get("_score"),
            })
        return hits


def _build_es_filter(filters: Optional[dict]) -> list[dict]:
    """把意图识别抽取的 filters 转 ES bool filter 子句(仅支持已知字段)。"""
    if not filters:
        return []
    clauses = []
    if filters.get("lang"):
        clauses.append({"term": {"lang": filters["lang"]}})
    if filters.get("url"):
        clauses.append({"term": {"url": filters["url"]}})
    if filters.get("published_after"):
        clauses.append({"range": {"published_time": {"gte": filters["published_after"]}}})
    return clauses
