"""Kafka 生产者封装: JSON 序列化, key=归一化 url。"""
from __future__ import annotations

import json
import logging
from typing import Any, Optional

from kafka import KafkaProducer

logger = logging.getLogger(__name__)


class Producer:
    def __init__(self, bootstrap_servers: str):
        self._p = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda k: (k or "").encode("utf-8"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode("utf-8"),
            acks="all",
            retries=3,
            linger_ms=50,
        )

    def send(self, topic: str, key: str, value: dict[str, Any]) -> None:
        """同步发送: flush 后返回, 便于上游标注状态/commit offset。"""
        future = self._p.send(topic, key=key, value=value)
        self._p.flush()
        future.get(timeout=30)  # 显式等待 ack, 失败抛异常
        logger.debug("kafka produced", extra={"topic": topic, "key": key})

    def close(self) -> None:
        try:
            self._p.flush()
        finally:
            self._p.close()
