"""rag schema 仓储: 用 psycopg3 同步连接执行原始 SQL(见 docs/rag_offline_pipeline_qdrant.md §3)。

调用方负责事务边界: 大多数方法是单语句自动提交; 批量替换 chunk_registry 的
replace_chunks() 内部用显式事务保证"删旧 + 插新"原子。
"""
from __future__ import annotations

from typing import Iterable, Optional
from uuid import UUID

import psycopg

from .models import ChunkRegistry, UrlState


class Repository:
    """封装 rag.url_state / rag.chunk_registry / rag.processing_failures 的读写。"""

    def __init__(self, dsn: str):
        self._dsn = dsn
        # autocommit=True: 默认每条语句即提交; 需要事务处用 with conn.transaction()。
        self._conn = psycopg.connect(dsn, autocommit=True)

    def close(self) -> None:
        self._conn.close()

    # ---------------- url_state ----------------

    def get_url_state(self, url: str) -> Optional[UrlState]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                SELECT url, content_hash, status, title, published_time, lang,
                       raw_html_path, chunk_count, last_crawl_time, last_checked_time,
                       error_message, created_at, updated_at,
                       author, article_id, article_path, ai_metadata_version, ai_generated_at
                FROM rag.url_state WHERE url = %s
                """,
                (url,),
            )
            row = cur.fetchone()
            if row is None:
                return None
            return UrlState(*row)

    def upsert_pending(self, url: str) -> None:
        """消费 rag.url.ingest 时: 不存在则建 pending 行; 已存在则不动(保留状态机)。"""
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO rag.url_state (url, status)
                VALUES (%s, 'pending')
                ON CONFLICT (url) DO NOTHING
                """,
                (url,),
            )

    def set_status(self, url: str, status: str, error_message: Optional[str] = None) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                "UPDATE rag.url_state SET status = %s, error_message = %s WHERE url = %s",
                (status, error_message, url),
            )

    def set_fetch_meta(
        self, url: str, raw_html_path: str, title: Optional[str] = None,
        lang: Optional[str] = None, published_time=None, author: Optional[str] = None,
    ) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                UPDATE rag.url_state
                SET raw_html_path = %s, title = COALESCE(%s, title),
                    lang = COALESCE(%s, lang),
                    published_time = COALESCE(%s, published_time),
                    author = COALESCE(%s, author)
                WHERE url = %s
                """,
                (raw_html_path, title, lang, published_time, author, url),
            )

    def set_content_hash(self, url: str, content_hash: str) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                "UPDATE rag.url_state SET content_hash = %s WHERE url = %s",
                (content_hash, url),
            )

    def update_last_checked(self, url: str) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                "UPDATE rag.url_state SET last_checked_time = now() WHERE url = %s", (url,)
            )

    def mark_success(self, url: str, chunk_count: int) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                UPDATE rag.url_state
                SET status = 'success', chunk_count = %s, last_crawl_time = now(),
                    error_message = NULL
                WHERE url = %s
                """,
                (chunk_count, url),
            )

    def set_article_asset(
        self, url: str, *, article_id: str, article_path: str,
        ai_metadata_version: int, ai_generated_at,
    ) -> None:
        """Article Asset 写完后调用(见 docs/temp.md §19): 记录 article_id/path/版本/生成时间。"""
        with self._conn.cursor() as cur:
            cur.execute(
                """
                UPDATE rag.url_state
                SET article_id = %s, article_path = %s,
                    ai_metadata_version = %s, ai_generated_at = %s
                WHERE url = %s
                """,
                (article_id, article_path, ai_metadata_version, ai_generated_at, url),
            )

    # ---------------- chunk_registry ----------------

    def get_chunk_point_ids(self, url: str) -> list[UUID]:
        with self._conn.cursor() as cur:
            cur.execute("SELECT point_id FROM rag.chunk_registry WHERE url = %s", (url,))
            return [r[0] for r in cur.fetchall()]

    def replace_chunks(self, url: str, chunks: Iterable[ChunkRegistry]) -> list[UUID]:
        """原子地用新 chunk 列表覆盖该 url 的 chunk_registry:
        1) 读旧 point_id 集合;
        2) 删掉不在新集合里的旧 point_id(由调用方对 Qdrant delete);
        3) upsert 新行;
        返回应从 Qdrant 删除的 stale point_id 列表。
        """
        new_list = list(chunks)
        new_ids = {c.point_id for c in new_list}
        with self._conn.transaction():
            with self._conn.cursor() as cur:
                cur.execute("SELECT point_id FROM rag.chunk_registry WHERE url = %s", (url,))
                old_ids = {r[0] for r in cur.fetchall()}
                stale = list(old_ids - new_ids)
                if stale:
                    cur.execute(
                        "DELETE FROM rag.chunk_registry WHERE url = %s AND point_id = ANY(%s)",
                        (url, list(stale)),
                    )
                for c in new_list:
                    cur.execute(
                        """
                        INSERT INTO rag.chunk_registry (point_id, url, chunk_index, section_path, token_count)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (point_id) DO UPDATE
                        SET chunk_index = EXCLUDED.chunk_index,
                            section_path = EXCLUDED.section_path,
                            token_count = EXCLUDED.token_count
                        """,
                        (c.point_id, c.url, c.chunk_index, c.section_path, c.token_count),
                    )
        return stale

    # ---------------- processing_failures ----------------

    def add_failure(
        self, url: Optional[str], stage: str, error_type: str, error_message: str,
        kafka_topic: Optional[str] = None, kafka_offset: Optional[int] = None,
        retry_count: int = 0,
    ) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO rag.processing_failures
                    (url, stage, error_type, error_message, kafka_topic, kafka_offset, retry_count)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (url, stage, error_type, error_message, kafka_topic, kafka_offset, retry_count),
            )
