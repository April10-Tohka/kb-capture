"""Embedder 服务(见 docs §5.3): 消费 rag.chunk.ready → 批量 Embedding → Qdrant upsert
→ 清理旧版本 chunk(diff chunk_registry) → 更新 url_state(success) → 产 rag.url.completed。

失败(Gemini 限流/超时等)转 rag.embed.failed。状态流转: extracting → embedding → success/embed_failed。
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from uuid import UUID

from ..config import Config
from ..core.embedding import GeminiEmbedder
from ..core.qdrant_store import QdrantStore
from ..db.models import ChunkRegistry
from ..db.repository import Repository
from ..kafka_io.consumer_base import BaseConsumer
from ..kafka_io.producer import Producer
from ..kafka_io.topics import RAG_CHUNK_READY, RAG_EMBED_FAILED, RAG_URL_COMPLETED

logger = logging.getLogger(__name__)


class EmbedderService(BaseConsumer):
    def __init__(self, cfg: Config, repo: Repository, producer: Producer,
                 embedder: GeminiEmbedder, store: QdrantStore):
        super().__init__(
            topic=RAG_CHUNK_READY,
            group_id="rag-embedder",
            bootstrap_servers=cfg.kafka_bootstrap,
            producer=producer,
            failed_topic=RAG_EMBED_FAILED,
        )
        self.cfg = cfg
        self.repo = repo
        self.embedder = embedder
        self.store = store

    def handle(self, value: dict) -> None:
        url = value["url"]
        chunks = value.get("chunks") or []
        content_hash_str = value.get("content_hash", "")
        if not chunks:
            raise ValueError("empty chunks")

        self.repo.set_status(url, "embedding")

        texts = [c.get("text", "") for c in chunks]
        vectors = self.embedder.embed_texts(texts)  # 失败抛异常 → rag.embed.failed

        points = [
            {"point_id": c["point_id"], "vector": vectors[i], "payload": c}
            for i, c in enumerate(chunks)
        ]
        self.store.upsert(points)

        # 覆盖 chunk_registry 并取回应删除的 stale point_id
        new_regs = [
            ChunkRegistry(
                point_id=UUID(c["point_id"]), url=url, chunk_index=c.get("chunk_index", i),
                section_path=c.get("section_path"), token_count=c.get("token_count"),
            )
            for i, c in enumerate(chunks)
        ]
        stale = self.repo.replace_chunks(url, new_regs)
        if stale:
            self.store.delete([str(s) for s in stale])

        self.repo.mark_success(url, len(chunks))
        self.producer.send(
            RAG_URL_COMPLETED,
            key=url,
            value={
                "url": url,
                "chunk_count": len(chunks),
                "content_hash": content_hash_str,
                "completed_time": datetime.now(timezone.utc).isoformat(),
            },
        )
        logger.info("embed done", extra={"url": url, "chunks": len(chunks)})


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [embedder] %(message)s")
    from .. import config as _config

    cfg = _config.load()
    repo = Repository(cfg.pg_dsn)
    producer = Producer(cfg.kafka_bootstrap)
    embedder = GeminiEmbedder(cfg.gemini_api_key, cfg.embedding_model)
    store = QdrantStore(cfg.qdrant_collection, cfg.embedding_dim, cfg.qdrant_url, cfg.qdrant_path)
    svc = EmbedderService(cfg, repo, producer, embedder, store)
    try:
        svc.run()
    finally:
        svc.close()
        producer.close()
        repo.close()


if __name__ == "__main__":
    main()
