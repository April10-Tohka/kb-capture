"""Phase 5 消费端入口：从 article.tasks 消费，跑通 A→B→C→D→E→F。

关键正确性保证（见 docs/architecture.md §3 消费语义）：
- enable_auto_commit=False + 手动 commit：先落库(notes)成功，再提交 offset。
- 若「落库成功但 commit 前崩溃」→ 重启重投 → process 发现 notes 已存在 → 跳过 A/B，
  不重复调 Gemini、不重复建行（at-least-once + 消费端幂等）。
- auto_offset_reset="earliest"：新消费组首次启动时从最早未提交位移消费，不丢历史任务。
- group_id="article-workers"：多实例可横向扩展，同 key(url_hash) 稳定落到同分区同实例。

Phase 9 可靠性增强（进程内有限重试 + DLQ）：
- process() 在 A/B/C 致命失败时抛出 ProcessingError(retryable=True)。
- 进程内有限重试：最多 MAX_RETRIES 次（指数退避），重试期间不提交 offset；
  崩溃则重启后由「未提交 offset 重投」兜底（at-least-once）。
- 达到上限(MAX_RETRIES)或不可重试：发布到 article.tasks.dlq 并置 tasks.status='dead'，
  再提交 offset，避免毒消息无限重投卡死消费组。
- 任一最终处置(成功 / 进 DLQ)后都提交 offset，消息不会在组内反复消费。

运行：python worker/consumer.py   （脚本会自动把 python/ 加入 sys.path）
"""
import json
import sys
import time
from pathlib import Path

# 让 `python worker/consumer.py` 在任意 cwd 都能 import common / worker
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from kafka import KafkaConsumer
from kafka.serializer import Deserializer

from common.config import KAFKA_BROKER
from common.db import SessionLocal
from common.repo_tasks import get_task_by_url_hash, set_task_status, increment_retry_count
from common.kafka_producer import publish
from worker.process import process, ProcessingError

TOPIC = "article.tasks"
DLQ_TOPIC = "article.tasks.dlq"
GROUP_ID = "article-workers"
MAX_RETRIES = 5       # 含首次共最多尝试 5 次，之后进 DLQ
_BACKOFF = 2.0        # 退避基数(秒)：第 n 次重试 sleep _BACKOFF * n


class _StringDeserializer(Deserializer):
    """实现 kafka.serializer.Deserializer 接口，消除 lambda 反序列化的 DeprecationWarning。"""

    def deserialize(self, topic, data):
        return data.decode("utf-8") if data else None


class _JsonDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return json.loads(data.decode("utf-8")) if data else None


def _inc_retry(url_hash: str) -> int:
    """递增该任务的 retry_count 并返回新值；任务不存在则返回 0。"""
    with SessionLocal() as s:
        task = get_task_by_url_hash(s, url_hash)
        if not task:
            return 0
        return increment_retry_count(s, task["id"])


def _mark_dead(url_hash: str, err: str) -> None:
    with SessionLocal() as s:
        task = get_task_by_url_hash(s, url_hash)
        if task:
            set_task_status(s, task["id"], "dead", error=err)
            s.commit()


def _to_dlq(url_hash, payload, err: str) -> None:
    """把处理失败的消息发布到 DLQ（失败不致命，仅记录）。"""
    try:
        publish(
            DLQ_TOPIC,
            url_hash,
            {"url_hash": url_hash, "payload": payload, "error": err},
        )
    except Exception as pe:
        print(f"⚠️ 发布到 DLQ 失败 key={url_hash}: {pe}")


def _process_with_retries(url_hash, payload) -> str:
    """进程内有限重试。返回 'ok'(已落库) 或 'dlq'(已进死信)。

    - 成功：返回 'ok'（由调用方提交 offset）。
    - 可重试且未达上限：指数退避后循环重试（期间不提交 offset）。
    - 不可重试 / 已达上限：进 DLQ + 置 status='dead' + 返回 'dlq'（由调用方提交 offset）。
    """
    last_err = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            process(url_hash, payload)
            return "ok"
        except ProcessingError as e:
            last_err = str(e)
            attempts = _inc_retry(url_hash)
            if not e.retryable or attempt >= MAX_RETRIES:
                _to_dlq(url_hash, payload, last_err)
                _mark_dead(url_hash, last_err)
                print(f"💀 处理失败(已进DLQ) key={url_hash} attempts={attempts}: {last_err}")
                return "dlq"
            print(f"❌ 处理失败 key={url_hash} (第{attempt}/{MAX_RETRIES}次, 将重试): {last_err}")
            time.sleep(_BACKOFF * attempt)
        except Exception as e:
            last_err = f"未预期错误: {e}"
            attempts = _inc_retry(url_hash)
            if attempt >= MAX_RETRIES:
                _to_dlq(url_hash, payload, last_err)
                _mark_dead(url_hash, last_err)
                print(f"💀 未预期错误(已进DLQ) key={url_hash} attempts={attempts}: {last_err}")
                return "dlq"
            print(f"❌ 未预期错误 key={url_hash} (第{attempt}/{MAX_RETRIES}次, 将重试): {last_err}")
            time.sleep(_BACKOFF * attempt)
    return "dlq"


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
            if payload is None:
                consumer.commit()
                continue
            result = _process_with_retries(url_hash, payload)
            # 无论成功还是进 DLQ，最终都提交 offset（避免组内反复消费 / 毒消息卡死）
            consumer.commit()
            if result == "ok":
                print(f"✅ 处理完成 key={url_hash}")
    except KeyboardInterrupt:
        print("\n👋 收到中断，退出消费者。")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
