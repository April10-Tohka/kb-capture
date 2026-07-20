"""Phase 9.5 消费端（搬运工 / Porter）。

三级处理链路的第一级：本进程**只做极速转发**，不处理任何业务逻辑。
- 从 Go 入队的 article.tasks 读消息；
- 立即 produce 到 article.tasks.process（真正干活的 topic）；
- 立即 commit offset（仅当转发成功才提交，保证 at-least-once）。

这样无论后续处理多慢 / 失败重试多少次，article.tasks 的消费进度永远向前，
新来的链接不会被慢消息阻塞（慢消息在 process topic 的并发 Worker 里消化）。

注意：本进程不 import worker.process，也不碰任何重依赖（Gemini/Qdrant/飞书），
启动极快、几乎不可能崩，只依赖 KafkaProducer。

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
from common.kafka_producer import publish
from common.topics import ARTICLE_TASKS, ARTICLE_TASKS_PROCESS

GROUP_ID = "article-porters"


class _StringDeserializer(Deserializer):
    """实现 kafka.serializer.Deserializer 接口，消除 lambda 反序列化的 DeprecationWarning。"""

    def deserialize(self, topic, data):
        return data.decode("utf-8") if data else None


class _JsonDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return json.loads(data.decode("utf-8")) if data else None


def _decode_key(key):
    return key.decode("utf-8") if isinstance(key, bytes) else key


def main() -> None:
    consumer = KafkaConsumer(
        ARTICLE_TASKS,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=GROUP_ID,
        enable_auto_commit=False,
        # 新消费组首次启动从最早未提交位移开始，把历史积压一并转发到 process topic
        auto_offset_reset="earliest",
        key_deserializer=_StringDeserializer(),
        value_deserializer=_JsonDeserializer(),
        # 拉取超时：控制 poll 阻塞，使 Ctrl+C 能及时响应
        consumer_timeout_ms=1000,
    )
    print(f"📥 搬运工已启动 (broker={KAFKA_BROKER}, {ARTICLE_TASKS} → {ARTICLE_TASKS_PROCESS}, group={GROUP_ID})")
    print("   把 article.tasks 极速转发到 article.tasks.process（Ctrl+C 退出）")

    try:
        while True:
            # 单条拉取（consumer_timeout_ms 返回空列表即让出，便于收中断）
            batch = consumer.poll(timeout_ms=1000)
            if not batch:
                continue
            for tp, records in batch.items():
                for msg in records:
                    key = _decode_key(msg.key)
                    if msg.value is None:
                        consumer.commit()
                        continue
                    try:
                        # 极速转发：publish 内部 send().get(timeout) 阻塞等发送成功
                        publish(ARTICLE_TASKS_PROCESS, key, msg.value)
                        # 转发成功才提交，确保 at-least-once（崩溃则重投转发）
                        consumer.commit()
                    except Exception as e:
                        print(f"⚠️ 转发失败(未提交, 待重投) key={key}: {e}")
                        # 不提交 → Kafka 重投本条，下次再转发
    except KeyboardInterrupt:
        print("\n👋 收到中断，退出搬运工。")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
