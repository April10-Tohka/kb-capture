"""Article Service(见 docs/temp.md §16/§18): 消费 rag.article.ready → AI 知识整理 → 写 Article Asset
→ 分块 → 产 rag.chunk.ready 交 Embedder。

状态流转: extracting → article_generating →(写 Asset + 分块) embedding(Embedder 接管) / article_failed。

职责边界:
  - 本服务负责"把清洗后 Markdown 变成 Article Asset(article.md + metadata.json + snapshot/)并产 rag.chunk.ready"。
  - Embedding / Qdrant 仍由 Embedder 负责(见 embedder_service.py), 保持 P0/P1 两阶段物理隔离。
  - 具体编排逻辑(纯落盘 + 分块)在 core/article_assembler.py, 便于单测。

迁移 snapshot 的源文件(html+meta)由 Fetcher 落在 data/raw/, 本服务生成 article_id 后迁到 article/snapshot/。
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Optional

from ..config import Config
from ..core.article import ArticleGenerator
from ..core.article_assembler import assemble_asset
from ..db.repository import Repository
from ..kafka_io.consumer_base import BaseConsumer
from ..kafka_io.producer import Producer
from ..kafka_io.topics import RAG_ARTICLE_FAILED, RAG_ARTICLE_READY, RAG_CHUNK_READY

logger = logging.getLogger(__name__)


class ArticleService(BaseConsumer):
    def __init__(
        self, cfg: Config, repo: Repository, producer: Producer,
        generator: Optional[ArticleGenerator] = None,
    ):
        super().__init__(
            topic=RAG_ARTICLE_READY,
            group_id="rag-article",
            bootstrap_servers=cfg.kafka_bootstrap,
            producer=producer,
            failed_topic=RAG_ARTICLE_FAILED,
        )
        self.cfg = cfg
        self.repo = repo
        self._generator = generator or ArticleGenerator(cfg.gemini_api_key, cfg.article_model)

    def handle(self, value: dict) -> None:
        url = value["url"]
        self.repo.set_status(url, "article_generating")
        logger.info("article generating", extra={"url": url})

        article_id, chunk_value = assemble_asset(
            value, library_dir=self.cfg.library_dir, generator=self._generator,
        )
        self.repo.set_article_asset(
            url, article_id=article_id,
            article_path=f"articles/{article_id}/article.md",
            ai_metadata_version=1, ai_generated_at=datetime.now(timezone.utc),
        )
        self.producer.send(RAG_CHUNK_READY, key=url, value=chunk_value)
        logger.info(
            "article asset written",
            extra={"url": url, "article_id": article_id,
                   "chunks": len(chunk_value.get("chunks") or [])},
        )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [article] %(message)s")
    from .. import config as _config

    cfg = _config.load()
    repo = Repository(cfg.pg_dsn)
    producer = Producer(cfg.kafka_bootstrap)
    generator = ArticleGenerator(cfg.gemini_api_key, cfg.article_model)
    svc = ArticleService(cfg, repo, producer, generator=generator)
    try:
        svc.run()
    finally:
        svc.close()
        producer.close()
        repo.close()


if __name__ == "__main__":
    main()
