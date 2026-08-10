"""日志消费者: 消费 rag.query.log → 写 rag.query_log(见 docs/rag_online_pipeline.md §9)。

主链路 fire-and-forget produce rag.query.log 后, 本消费者异步写库, 不阻塞响应。
"""
from __future__ import annotations

import logging

from .config import Config
from .db.query_log_repo import QueryLogRepo
from .kafka_io.consumer_base import BaseConsumer
from .kafka_io.topics import RAG_QUERY_LOG

logger = logging.getLogger(__name__)


class LoggingConsumer(BaseConsumer):
    def __init__(self, cfg: Config, repo: QueryLogRepo):
        super().__init__(RAG_QUERY_LOG, "rag-online-logging", cfg.kafka_bootstrap)
        self.repo = repo

    def handle(self, value: dict, key: str) -> None:
        self.repo.insert(value)
        logger.debug("query_log written", extra={"key": key})


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [logging] %(message)s")
    from . import config as _config

    cfg = _config.load()
    repo = QueryLogRepo(cfg.pg_dsn)
    svc = LoggingConsumer(cfg, repo)
    try:
        svc.run()
    finally:
        svc.close()
        repo.close()


if __name__ == "__main__":
    main()
