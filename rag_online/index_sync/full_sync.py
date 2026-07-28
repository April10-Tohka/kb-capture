"""全量 ES 同步脚本(见 docs/rag_online_pipeline.md §8.3)。

手动触发, 不在主链路。首次启用或 ES 重建时跑:
    python -m rag_online.index_sync.full_sync

scroll Qdrant 全量 point → bulk index ES。不处理删除(全量重建场景, 建议先删 ES index 再跑)。
"""
from __future__ import annotations

import logging

from ..config import Config
from ..qdrant_client import QdrantReader
from .es_client import ESClient

logger = logging.getLogger(__name__)

BATCH_SIZE = 500


def run_full_sync(cfg: Config) -> None:
    reader = QdrantReader(cfg.qdrant_collection, cfg.qdrant_url, cfg.qdrant_path)
    es = ESClient(cfg.es_host, cfg.es_index)

    # scroll Qdrant 全量
    client = reader._ensure()  # noqa: SLF001
    total = 0
    offset = None
    while True:
        points, offset = client.scroll(
            collection_name=cfg.qdrant_collection,
            limit=BATCH_SIZE,
            offset=offset,
            with_payload=True,
        )
        if not points:
            break
        docs = []
        for p in points:
            payload = p.payload or {}
            docs.append({
                "point_id": str(p.id),
                "text": payload.get("text", ""),
                "url": payload.get("url", ""),
                "title": payload.get("title"),
                "section_path": payload.get("section_path"),
                "lang": payload.get("lang"),
                "published_time": payload.get("published_time"),
            })
        es.bulk_index(docs)
        total += len(docs)
        logger.info("bulk indexed", extra={"batch": len(docs), "total": total})
        if not offset:
            break

    logger.info("full sync done", extra={"total_indexed": total})


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [es-full-sync] %(message)s")
    from .. import config as _config

    cfg = _config.load()
    run_full_sync(cfg)


if __name__ == "__main__":
    main()
