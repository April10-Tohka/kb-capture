"""Kafka 消费者基类: 手动提交 offset + 失败转 *.failed topic(见 docs §2 设计要点)。

处理成功后才 commit; 处理抛异常时把"原始消息 + 错误信息"投到对应 *.failed topic
(DLQ 消费者做指数退避重投), 随后仍 commit 以避免无限重消费同一条。
"""
from __future__ import annotations

import logging
from typing import Any, Optional

from kafka import KafkaConsumer

from .producer import Producer

logger = logging.getLogger(__name__)


class BaseConsumer:
    def __init__(
        self,
        topic: str,
        group_id: str,
        bootstrap_servers: str,
        producer: Producer,
        failed_topic: Optional[str] = None,
        auto_offset_reset: str = "earliest",
    ):
        self._topic = topic
        self._failed_topic = failed_topic
        self._producer = producer
        self._bootstrap_servers = bootstrap_servers
        self._group_id = group_id
        self._auto_offset_reset = auto_offset_reset
        # 懒连接: 不在 __init__ 建 KafkaConsumer, 便于无 broker 环境下实例化/单测。
        # 真正连接推迟到 run() / _ensure_consumer()。
        self._consumer = None

    def handle(self, value: dict[str, Any]) -> None:
        """子类实现: 处理一条消息(已反序列化为 dict)。抛异常即视为失败。"""
        raise NotImplementedError

    def _ensure_consumer(self) -> KafkaConsumer:
        """首次调用时创建 KafkaConsumer(连接 broker), 之后复用。"""
        if self._consumer is None:
            self._consumer = KafkaConsumer(
                self._topic,
                bootstrap_servers=self._bootstrap_servers,
                group_id=self._group_id,
                enable_auto_commit=False,
                auto_offset_reset=self._auto_offset_reset,
                key_deserializer=lambda b: (b.decode("utf-8") if b else ""),
                value_deserializer=_json_loads,
                consumer_timeout_ms=1000,  # 让迭代可被打断(便于优雅退出轮询)
            )
        return self._consumer

    def run(self) -> None:
        logger.info("consumer started", extra={"topic": self._topic})
        self._ensure_consumer()
        for msg in self._consumer:
            value = msg.value or {}
            url = value.get("url") or msg.key or ""
            try:
                self.handle(value)
                self._consumer.commit()
                logger.debug("handled ok", extra={"topic": self._topic, "url": url})
            except Exception as e:  # noqa: BLE001
                logger.exception("handle failed", extra={"topic": self._topic, "url": url})
                if self._failed_topic:
                    self._producer.send(
                        self._failed_topic,
                        key=url,
                        value={
                            "url": url,
                            "error_type": type(e).__name__,
                            "error_message": str(e),
                            "retry_count": 0,
                            "origin_topic": self._topic,
                            "origin_value": value,
                        },
                    )
                # 无论是否投 failed, 都 commit 以免无限重消费; 重试交给 DLQ。
                self._consumer.commit()

    def close(self) -> None:
        if self._consumer is None:
            return
        try:
            self._consumer.commit()
        except Exception:  # noqa: BLE001
            pass
        self._consumer.close()


def _json_loads(b: Optional[bytes]) -> dict[str, Any]:
    import json
    if not b:
        return {}
    return json.loads(b.decode("utf-8"))
