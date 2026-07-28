"""增量 ES 同步: 消费离线 rag.url.completed → 从 Qdrant 按 url 拉 chunk → bulk index ES + 删 stale(见 docs/rag_online_pipeline.md §8.2)。

在线侧独有, 不改离线代码。在线消费离线的"完成事件"是数据事件订阅, 非代码依赖。
任一步失败不提交 offset(at-least-once; ES upsert 幂等)。
"""
from __future__ import annotations

import json
import logging

from kafka import KafkaConsumer

from ..config import Config
from ..qdrant_client import QdrantReader
from .es_client import ESClient

logger = logging.getLogger(__name__)

# 离线产出的完成事件 topic(契约见 contracts/kafka_topics.md)
RAG_URL_COMPLETED = "rag.url.completed"


class IncrementalSync:
    """消费 rag.url.completed, 维护 ES index 与 Qdrant 一致。"""

    def __init__(self, cfg: Config, reader: QdrantReader, es: ESClient):
        self._cfg = cfg
        self._reader = reader
        self._es = es
        self._consumer = KafkaConsumer(
            RAG_URL_COMPLETED,
            bootstrap_servers=cfg.kafka_bootstrap,
            group_id="rag-online-es-sync",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            key_deserializer=lambda b: (b.decode("utf-8") if b else ""),
            value_deserializer=lambda b: (json.loads(b.decode("utf-8")) if b else {}),
            consumer_timeout_ms=1000,
        )

    def run(self) -> None:
        logger.info("es incremental sync started", extra={"topic": RAG_URL_COMPLETED})
        for msg in self._consumer:
            value = msg.value or {}
            url = value.get("url") or msg.key or ""
            try:
                self._sync_url(url)
            except Exception:  # noqa: BLE001
                logger.exception("es sync failed, will retry", extra={"url": url})
                # 不 commit, 下一轮重试(at-least-once; ES upsert 幂等)
                continue
            self._consumer.commit()

    def _sync_url(self, url: str) -> None:
        """同步单个 url: Qdrant 拉 chunk → ES bulk index → 删 ES 里的 stale。"""
        # 1) 从 Qdrant 按 url 拉当前所有 chunk
        chunks = self._reader.scroll_by_url(url)
        if not chunks:
            logger.warning("no chunks in qdrant for url, skip es sync", extra={"url": url})
            return

        # 2) bulk index 到 ES(_id = point_id)
        self._es.bulk_index(chunks)

        # 3) 删 ES 里该 url 但不在当前 chunk 集合中的 stale 文档
        current_ids = {c["point_id"] for c in chunks}
        existing_ids = set(self._es.get_ids_by_url(url))
        stale = list(existing_ids - current_ids)
        if stale:
            self._es.bulk_delete(stale)

        logger.info("es synced", extra={"url": url, "indexed": len(chunks), "deleted_stale": len(stale)})

    def close(self) -> None:
        try:
            self._consumer.commit()
        except Exception:  # noqa: BLE001
            pass
        self._consumer.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [es-sync] %(message)s")
    from .. import config as _config

    cfg = _config.load()
    reader = QdrantReader(cfg.qdrant_collection, cfg.qdrant_url, cfg.qdrant_path)
    es = ESClient(cfg.es_host, cfg.es_index)
    svc = IncrementalSync(cfg, reader, es)
    try:
        svc.run()
    finally:
        svc.close()


if __name__ == "__main__":
    main()
