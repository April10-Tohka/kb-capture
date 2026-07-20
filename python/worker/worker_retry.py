"""Phase 9.5 延迟重试层（Retry Worker）— 三级处理链路的第三级。

Kafka 没有原生延时队列，这里用「时间戳记录法」实现退避重试：
- Worker 处理失败时，把消息发到 article.tasks.retry，payload 带 retry_at(绝对到期时间戳)
  与 retry_count（当前已尝试次数）；
- 本进程消费 article.tasks.retry：
  * 若 now < retry_at：还没到重试时间 → 把消息**原样重新发回 retry topic**（保留 retry_count
    给 Worker 兜底计数），提交本条 offset（再投不会丢），并按剩余时间睡眠节流；
  * 若 now >= retry_at：时间已到 → 剥掉 retry_at 后发回 article.tasks.process
    重新处理，提交 offset。

关键修正：本进程每消费一条消息都必须「提交 offset」，否则 Kafka consumer 的 position 已前进，
未提交的消息在正常轮询中不会重新投递（只会在重平衡/重启时重投），会导致消息静默卡死。
睡眠只是节流手段，不能替代「重新入队 + 提交」。

retry_count 由 Worker 持久化到 PostgreSQL；即使 DB 短暂不可用，payload 里的 retry_count
也能兜底防止无限循环（worker_process._fallback_attempts）。

运行：python worker/worker_retry.py   （脚本会自动把 python/ 加入 sys.path）
"""
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from kafka import KafkaConsumer, TopicPartition, OffsetAndMetadata
from kafka.serializer import Deserializer

from common.config import KAFKA_BROKER
from common.kafka_producer import publish
from common.topics import ARTICLE_TASKS_RETRY, ARTICLE_TASKS_PROCESS

GROUP_ID = "article-retry"

# 睡眠上限（秒）：长退避时最多每次睡这么久，再重新入队循环，避免一条消息占满进程
_MAX_SLEEP_SECONDS = 5.0


class _StringDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return data.decode("utf-8") if data else None


class _JsonDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return json.loads(data.decode("utf-8")) if data else None


def _decode_key(key):
    return key.decode("utf-8") if isinstance(key, bytes) else key


def _strip_retry_at(payload: dict) -> dict:
    """剥掉 retry_at（到期时间），保留 retry_count 以便 Worker 兜底计数。"""
    clean = dict(payload)
    clean.pop("retry_at", None)
    return clean


def _parse_retry_at(raw, default: datetime) -> datetime:
    try:
        dt = datetime.fromisoformat(raw) if raw else default
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except (ValueError, TypeError):
        return default


def _commit_one(consumer, msg) -> None:
    consumer.commit({
        TopicPartition(msg.topic, msg.partition): OffsetAndMetadata(msg.offset + 1, "")
    })


def main() -> None:
    consumer = KafkaConsumer(
        ARTICLE_TASKS_RETRY,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        key_deserializer=_StringDeserializer(),
        value_deserializer=_JsonDeserializer(),
        consumer_timeout_ms=1000,
        # 一次只处理一条，便于逐条提交 offset + 节流睡眠
        max_poll_records=1,
    )
    print(f"📥 延迟重试 Worker 已启动 (broker={KAFKA_BROKER}, topic={ARTICLE_TASKS_RETRY}, group={GROUP_ID})")
    print("   未到期则原样重投 retry topic 并睡眠节流，到期则发回 process topic 重试（Ctrl+C 退出）")

    try:
        while True:
            batch = consumer.poll(timeout_ms=1000)
            if not batch:
                continue
            for _tp, records in batch.items():
                for msg in records:
                    key = _decode_key(msg.key)
                    if msg.value is None:
                        _commit_one(consumer, msg)
                        continue

                    payload = msg.value
                    now = datetime.now(timezone.utc)
                    retry_at = _parse_retry_at(payload.get("retry_at"), now)

                    if now < retry_at:
                        # 未到期：原样发回 retry topic（保留 retry_count），提交 offset，睡眠节流
                        publish(ARTICLE_TASKS_RETRY, key, payload)
                        _commit_one(consumer, msg)
                        remaining = (retry_at - now).total_seconds()
                        if remaining > 0.1:
                            time.sleep(min(remaining, _MAX_SLEEP_SECONDS))
                    else:
                        # 已到期：发回 process topic 重新处理，提交 offset
                        publish(ARTICLE_TASKS_PROCESS, key, _strip_retry_at(payload))
                        _commit_one(consumer, msg)
                        print(f"🔄 重试到期 key={key} → 发回 {ARTICLE_TASKS_PROCESS}")
    except KeyboardInterrupt:
        print("\n👋 收到中断，退出重试 Worker。")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
