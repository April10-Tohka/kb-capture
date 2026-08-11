"""Extractor 服务(见 docs/temp.md §16/§18): 消费 rag.content.fetched → 提取 Markdown
→ 内容 hash 去重 → 产 rag.article.ready(markdown + 元信息, 不分块)。

状态流转: fetching → extracting →(hash 命中 success; 低质量 low_quality; 成功产 article.ready 交 ArticleService)。
分块职责移到 ArticleService(M4)。
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Optional

from ..config import Config
from ..core import extract
from ..core.metadata import content_hash
from ..db.repository import Repository
from ..kafka_io.consumer_base import BaseConsumer
from ..kafka_io.producer import Producer
from ..kafka_io.topics import RAG_ARTICLE_READY, RAG_CONTENT_FETCHED, RAG_EXTRACT_FAILED
from ..storage.raw_snapshot import load_snapshot

logger = logging.getLogger(__name__)


class ExtractError(Exception):
    pass


def _parse_dt(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:  # noqa: BLE001
        return None


class ExtractorService(BaseConsumer):
    def __init__(self, cfg: Config, repo: Repository, producer: Producer):
        super().__init__(
            topic=RAG_CONTENT_FETCHED,
            group_id="rag-extractor",
            bootstrap_servers=cfg.kafka_bootstrap,
            producer=producer,
            failed_topic=RAG_EXTRACT_FAILED,
        )
        self.cfg = cfg
        self.repo = repo

    def handle(self, value: dict) -> None:
        url = value["url"]
        self.repo.set_status(url, "extracting")

        # raw_html_path 优先取消息体, 缺失则回查 url_state(DLQ 重投时可能不带)
        raw_html_path = value.get("raw_html_path")
        if not raw_html_path:
            st = self.repo.get_url_state(url)
            raw_html_path = st.raw_html_path if st else None
        if not raw_html_path:
            raise ExtractError("missing raw_html_path")

        html, _meta = load_snapshot(raw_html_path)
        result = extract.extract(html)
        if result is None:
            self.repo.set_status(url, "low_quality")
            raise ExtractError("low quality / empty content")

        markdown = result["markdown"]
        new_hash = content_hash(markdown)

        # 内容 hash 去重: 未变化则仅更新 last_checked, 不产 article.ready
        state = self.repo.get_url_state(url)
        if state and state.content_hash == new_hash:
            self.repo.update_last_checked(url)
            self.repo.set_status(url, "success")
            logger.info("content unchanged, skip", extra={"url": url})
            return

        # 更新 content_hash + 元信息(含 author)
        self.repo.set_content_hash(url, new_hash)
        self.repo.set_fetch_meta(
            url, raw_html_path, title=result.get("title"), lang=result.get("lang"),
            published_time=_parse_dt(result.get("published_time")),
            author=result.get("author"),
        )

        # 产 rag.article.ready(markdown + 元信息, 不分块; 分块由 ArticleService 负责)
        self.producer.send(
            RAG_ARTICLE_READY,
            key=url,
            value={
                "url": url,
                "markdown": markdown,
                "title": result.get("title"),
                "author": result.get("author"),
                "lang": result.get("lang"),
                "published_time": result.get("published_time"),
                "content_hash": new_hash,
                "raw_html_path": str(raw_html_path),
                "fetch_time": value.get("fetch_time"),
                "http_status": value.get("http_status"),
                "final_url": value.get("final_url"),
                "fetch_method": value.get("fetch_method"),
            },
        )
        logger.info("article ready", extra={"url": url})


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [extractor] %(message)s")
    from .. import config as _config

    cfg = _config.load()
    repo = Repository(cfg.pg_dsn)
    producer = Producer(cfg.kafka_bootstrap)
    svc = ExtractorService(cfg, repo, producer)
    try:
        svc.run()
    finally:
        svc.close()
        producer.close()
        repo.close()


if __name__ == "__main__":
    main()
