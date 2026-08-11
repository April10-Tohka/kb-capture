"""Fetcher 服务(见 docs §5.1): 消费 rag.url.ingest → 抓取 HTML → 落盘快照 → 产 rag.content.fetched。

状态流转: pending → fetching →(成功交由 Extractor; 失败 fetch_failed)。
失败(404/403/重试耗尽)抛 FetchError, 由 BaseConsumer 转 rag.fetch.failed。
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

from ..config import Config
from ..core import fetch
from ..db.repository import Repository
from ..kafka_io.consumer_base import BaseConsumer
from ..kafka_io.producer import Producer
from ..kafka_io.topics import RAG_CONTENT_FETCHED, RAG_FETCH_FAILED, RAG_URL_INGEST
from ..storage.raw_snapshot import save_snapshot

logger = logging.getLogger(__name__)


class FetcherService(BaseConsumer):
    def __init__(self, cfg: Config, repo: Repository, producer: Producer):
        super().__init__(
            topic=RAG_URL_INGEST,
            group_id="rag-fetcher",
            bootstrap_servers=cfg.kafka_bootstrap,
            producer=producer,
            failed_topic=RAG_FETCH_FAILED,
        )
        self.cfg = cfg
        self.repo = repo

    def handle(self, value: dict) -> None:
        url = value["url"]
        self.repo.upsert_pending(url)
        self.repo.set_status(url, "fetching")
        logger.info("fetching", extra={"url": url})
        try:
            html, http_status, content_type, final_url, fetch_method = fetch.fetch(
                url, timeout=self.cfg.fetch_timeout, max_retries=self.cfg.fetch_max_retries
            )
        except fetch.FetchError as e:
            self.repo.set_status(url, "fetch_failed", str(e))
            raise  # BaseConsumer → rag.fetch.failed

        raw_html_path = save_snapshot(
            url, self.cfg.raw_dir, html, http_status, content_type,
            final_url=final_url, fetch_method=fetch_method,
        )
        self.repo.set_fetch_meta(url, str(raw_html_path))
        self.producer.send(
            RAG_CONTENT_FETCHED,
            key=url,
            value={
                "url": url,
                "raw_html_path": str(raw_html_path),
                "fetch_time": datetime.now(timezone.utc).isoformat(),
                "http_status": http_status,
                "final_url": final_url,
                "fetch_method": fetch_method,
            },
        )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [fetcher] %(message)s")
    from .. import config as _config

    cfg = _config.load()
    repo = Repository(cfg.pg_dsn)
    producer = Producer(cfg.kafka_bootstrap)
    svc = FetcherService(cfg, repo, producer)
    try:
        svc.run()
    finally:
        svc.close()
        producer.close()
        repo.close()


if __name__ == "__main__":
    main()
