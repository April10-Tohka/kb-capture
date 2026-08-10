"""rag.query_log 写入(psycopg3 同步, 见 docs/rag_online_pipeline.md §9)。

由 logging_consumer 消费 rag.query.log 后调用。表结构与离线表同 schema(rag)不同表, 物理隔离。
"""
from __future__ import annotations

import json
from typing import Any
from uuid import UUID

import psycopg


class QueryLogRepo:
    def __init__(self, dsn: str):
        self._conn = psycopg.connect(dsn, autocommit=True)

    def close(self) -> None:
        self._conn.close()

    def insert(self, log: dict[str, Any]) -> None:
        """插入一条 query_log。log 字段对应 rag.query.log 消息体。"""
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO rag.query_log
                    (id, message_id, chat_id, raw_query, rewritten_query, intent,
                     retrieved_point_ids, reranked_point_ids, answer, status, latency_ms)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    str(log["id"]),
                    log.get("message_id"),
                    log.get("chat_id"),
                    log.get("raw_query", ""),
                    log.get("rewritten_query"),
                    log.get("intent"),
                    json.dumps(log["retrieved_point_ids"]) if log.get("retrieved_point_ids") else None,
                    json.dumps(log["reranked_point_ids"]) if log.get("reranked_point_ids") else None,
                    log.get("answer"),
                    log.get("status"),
                    log.get("latency_ms"),
                ),
            )
