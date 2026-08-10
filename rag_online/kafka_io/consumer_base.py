"""Kafka 消费者基类: 手动 commit, 异常兜底。独立实现, 不复用 rag_pipeline。"""
from __future__ import annotations

import json
import logging
from typing import Any, Optional

from kafka import KafkaConsumer

logger = logging.getLogger(__name__)


class BaseConsumer:
    def __init__(self, topic: str, group_id: str, bootstrap_servers: str):
        self._topic = topic
        self._consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            key_deserializer=lambda b: (b.decode("utf-8") if b else ""),
            value_deserializer=_json_loads,
            consumer_timeout_ms=1000,
        )

    def handle(self, value: dict[str, Any], key: str) -> None:
        """子类实现: 处理一条消息。抛异常视为失败。"""
        raise NotImplementedError

    def run(self) -> None:
        logger.info("consumer started", extra={"topic": self._topic})
        for msg in self._consumer:
            value = msg.value or {}
            key = msg.key or ""
            try:
                self.handle(value, key)
                self._consumer.commit()
            except Exception:  # noqa: BLE001
                logger.exception("handle failed", extra={"topic": self._topic, "key": key})
                self._consumer.commit()  # commit 跳过, 避免无限重消费

    def close(self) -> None:
        try:
            self._consumer.commit()
        except Exception:  # noqa: BLE001
            pass
        self._consumer.close()


def _json_loads(b: Optional[bytes]) -> dict[str, Any]:
    if not b:
        return {}
    return json.loads(b.decode("utf-8"))
