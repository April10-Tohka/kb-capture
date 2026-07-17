"""Phase 9: Python 侧 Kafka 生产者（用于把失败消息发布到 DLQ）。

惰性单例：仅在处理失败、需要进 DLQ 时才建立连接，平时不占用资源。
依赖 kafka-python（consumer 已使用）。
"""
import json

from kafka import KafkaProducer

from common.config import KAFKA_BROKER

_producer = None


def get_producer() -> KafkaProducer:
    global _producer
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )
    return _producer


def publish(topic: str, key: str | None, value: dict) -> None:
    """发布到指定 topic（如 DLQ）。阻塞等待发送结果以暴露底层错误。"""
    fut = get_producer().send(topic, key=key, value=value)
    fut.get(timeout=10)
