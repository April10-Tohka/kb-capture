"""DLQ 重试消费者(见 docs §2): 消费 3 个 *.failed topic, 指数退避后重投回原 topic;
超过最大重试次数则写入 rag.processing_failures 并停止重试, 等待人工介入。

重试计数通过 origin 消息里的 _retry_count 字段在重投链上传递(无状态, 不依赖 DB 计数):
  - 服务首次失败 → failed.retry_count = 0
  - DLQ: rc < max → 退避 2^rc 秒 → 重投 origin(origin_value 带 _retry_count = rc+1)
  - DLQ: rc >= max → processing_failures + 停止
  - 服务再次失败 → failed.retry_count = 当前 _retry_count(来自 value)
"""
from __future__ import annotations

import json
import logging
import time

from kafka import KafkaConsumer

from ..config import Config
from ..db.repository import Repository
from ..kafka_io.producer import Producer
from ..kafka_io.topics import ALL_FAILED_TOPICS, ORIGIN_TOPIC_OF

logger = logging.getLogger(__name__)

# origin_topic → 失败阶段名(写入 processing_failures.stage)
STAGE_OF = {
    "rag.url.ingest": "fetch",
    "rag.content.fetched": "extract",
    "rag.article.ready": "article",
    "rag.chunk.ready": "embed",
}


class RetryConsumer:
    def __init__(self, cfg: Config, repo: Repository, producer: Producer):
        self.cfg = cfg
        self.repo = repo
        self.producer = producer
        self._consumer = KafkaConsumer(
            *ALL_FAILED_TOPICS,
            bootstrap_servers=cfg.kafka_bootstrap,
            group_id="rag-dlq",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            key_deserializer=lambda b: (b.decode("utf-8") if b else ""),
            value_deserializer=lambda b: (json.loads(b.decode("utf-8")) if b else {}),
            consumer_timeout_ms=1000,
        )

    def run(self) -> None:
        logger.info("dlq consumer started", extra={"topics": list(ALL_FAILED_TOPICS)})
        for msg in self._consumer:
            value = msg.value or {}
            try:
                self._handle(value)
            except Exception:  # noqa: BLE001
                logger.exception("dlq handle error", extra={"url": value.get("url")})
            self._consumer.commit()

    def _handle(self, value: dict) -> None:
        url = value.get("url") or ""
        origin_topic = value.get("origin_topic")
        rc = int(value.get("retry_count", 0))
        error_type = value.get("error_type", "")
        error_message = value.get("error_message", "")

        if rc >= self.cfg.dlq_max_retries:
            stage = STAGE_OF.get(origin_topic or "", "unknown")
            self.repo.add_failure(
                url=url, stage=stage, error_type=error_type, error_message=error_message,
                kafka_topic=origin_topic, retry_count=rc,
            )
            logger.warning("dlq retries exhausted, logged to processing_failures",
                           extra={"url": url, "stage": stage, "retry": rc})
            return

        # 指数退避(阻塞; 个人项目单消费者低并发可接受)
        backoff = 2 ** rc
        logger.info("dlq backing off before retry", extra={"url": url, "retry": rc, "backoff_s": backoff})
        time.sleep(backoff)

        origin_value = dict(value.get("origin_value") or {})
        origin_value["_retry_count"] = rc + 1
        if not origin_topic:
            logger.error("dlq message missing origin_topic, drop", extra={"url": url})
            return
        self.producer.send(origin_topic, key=url, value=origin_value)

    def close(self) -> None:
        try:
            self._consumer.commit()
        except Exception:  # noqa: BLE001
            pass
        self._consumer.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [dlq] %(message)s")
    from .. import config as _config

    cfg = _config.load()
    repo = Repository(cfg.pg_dsn)
    producer = Producer(cfg.kafka_bootstrap)
    svc = RetryConsumer(cfg, repo, producer)
    try:
        svc.run()
    finally:
        svc.close()
        producer.close()
        repo.close()


if __name__ == "__main__":
    main()
