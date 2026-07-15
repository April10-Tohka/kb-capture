"""Phase 5 消费端入口：从 article.tasks 消费，跑通 A→B→C。

关键正确性保证（见 docs/architecture.md §3 消费语义）：
- enable_auto_commit=False + 手动 commit：先落库(notes)成功，再提交 offset。
- 若「落库成功但 commit 前崩溃」→ 重启重投 → process 发现 notes 已存在 → 跳过 A/B，
  不重复调 Gemini、不重复建行（at-least-once + 消费端幂等）。
- auto_offset_reset="earliest"：新消费组首次启动时从最早未提交位移消费，不丢历史任务。
- group_id="article-workers"：多实例可横向扩展，同 key(url_hash) 稳定落到同分区同实例。

运行：python worker/consumer.py   （脚本会自动把 python/ 加入 sys.path）
"""
import json
import sys
from pathlib import Path

# 让 `python worker/consumer.py` 在任意 cwd 都能 import common / worker
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from kafka import KafkaConsumer
from kafka.serializer import Deserializer

from common.config import KAFKA_BROKER
from worker.process import process

TOPIC = "article.tasks"
GROUP_ID = "article-workers"


class _StringDeserializer(Deserializer):
    """实现 kafka.serializer.Deserializer 接口，消除 lambda 反序列化的 DeprecationWarning。"""

    def deserialize(self, topic, data):
        return data.decode("utf-8") if data else None


class _JsonDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return json.loads(data.decode("utf-8")) if data else None


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        key_deserializer=_StringDeserializer(),
        value_deserializer=_JsonDeserializer(),
    )
    print(f"📥 Kafka 消费者已启动 (broker={KAFKA_BROKER}, topic={TOPIC}, group={GROUP_ID})")
    print("   等待 article.tasks 消息... (Ctrl+C 退出)")

    try:
        for msg in consumer:
            url_hash = msg.key  # 来自 Go relay，= url 的 sha256 hex
            payload = msg.value  # Meta JSON: {url, source, ...}
            try:
                process(url_hash, payload)
            except Exception as e:
                # 处理失败：不 commit → 触发重投（靠 notes 幂等兜底）
                print(f"❌ 处理失败 key={url_hash}: {e}（不提交 offset，等待重投）")
                continue
            # 先落库后提交（at-least-once 语义）
            consumer.commit()
    except KeyboardInterrupt:
        print("\n👋 收到中断，退出消费者。")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
