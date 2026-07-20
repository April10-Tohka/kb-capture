"""Phase 9.5 处理端（Worker）— 三级处理链路的第二级。

从 article.tasks.process 消费消息，用 ThreadPoolExecutor 并发处理（默认 4 个线程）：
- 并发控制：避免瞬间高并发把 Gemini / 飞书 API 限流，或把宿主机 I/O 打满；
- 非阻塞：Worker 内部不再有 time.sleep（重试走独立的 retry topic + retry_worker）；
- 连续提交 offset：按接收顺序(队头)提交，保证 at-least-once 且无空洞（崩溃重投由
  notes 幂等去重兜底，最多重复干活、不会丢消息）。

失败处置（替代旧的进程内 time.sleep 重试）：
- 可重试且 retry_count < MAX_RETRIES：把消息发到 article.tasks.retry（带 retry_at 退避时间戳）；
- 不可重试 / 达到上限：置 tasks.status='dead' + 发到 article.tasks.dlq，提交 offset（不再无限重投）。

运行：python worker/worker_process.py   （脚本会自动把 python/ 加入 sys.path）
"""
import json
import sys
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeout
from datetime import datetime, timezone, timedelta
from pathlib import Path

# 让 `python worker/worker_process.py` 在任意 cwd 都能 import common / worker
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from kafka import KafkaConsumer, TopicPartition, OffsetAndMetadata
from kafka.serializer import Deserializer

from common.config import KAFKA_BROKER, WORKER_CONCURRENCY, WORKER_PROCESS_TIMEOUT
from common.db import SessionLocal
from common.repo_tasks import get_task_by_url_hash, set_task_status, increment_retry_count
from common.kafka_producer import publish
from common.topics import ARTICLE_TASKS_PROCESS, ARTICLE_TASKS_RETRY, ARTICLE_TASKS_DLQ
from worker.process import process, ProcessingError

GROUP_ID = "article-workers"

MAX_RETRIES = 5          # 失败累计达到该次数则进 DLQ（首跑 + 最多 4 次重试）
_BASE_BACKOFF = 2        # 退避基数(秒)
_MAX_BACKOFF = 60        # 退避上限(秒)


class _StringDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return data.decode("utf-8") if data else None


class _JsonDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return json.loads(data.decode("utf-8")) if data else None


# ============================ 安全版 DB / 投递辅助 ============================
def _safe_inc_retry(url_hash: str) -> int:
    try:
        with SessionLocal() as s:
            task = get_task_by_url_hash(s, url_hash)
            if not task:
                return 0
            count = increment_retry_count(s, task["id"])
            s.commit()  # 关键：持久化 retry_count，否则每次重投都读到旧值
            return count
    except Exception as e:
        print(f"⚠️ 递增 retry_count 失败 key={url_hash}: {e}")
        return 0


def _fallback_attempts(url_hash: str, payload: dict) -> int:
    """当 DB 递增失败/异常时，用消息 payload 里的 retry_count 兜底，避免无限重试。"""
    payload_count = payload.get("retry_count") or 0
    return int(payload_count) + 1


def _safe_mark_dead(url_hash: str, err: str) -> None:
    try:
        with SessionLocal() as s:
            task = get_task_by_url_hash(s, url_hash)
            if task:
                set_task_status(s, task["id"], "dead", error=err)
                s.commit()
    except Exception as e:
        print(f"⚠️ 置 tasks.status='dead' 失败 key={url_hash}: {e}")


def _safe_publish(topic: str, key, value: dict) -> bool:
    try:
        publish(topic, key, value)
        return True
    except Exception as e:
        print(f"⚠️ 发布到 {topic} 失败 key={key}: {e}")
        return False


def _safe_to_dlq(url_hash, payload, err: str) -> None:
    _safe_publish(ARTICLE_TASKS_DLQ, url_hash, {"url_hash": url_hash, "payload": payload, "error": err})


def _backoff_seconds(attempts: int) -> float:
    """指数退避（封顶）：第 1 次失败 → 2s，第 2 → 4s，第 3 → 8s，第 4 → 16s，上限 60s。"""
    return min(_BASE_BACKOFF * (2 ** (attempts - 1)), _MAX_BACKOFF)


# ============================ 单条消息处理 ============================
def _process_one(url_hash: str, payload: dict) -> None:
    """跑完整流水线；失败时按重试策略决定进 retry topic 还是 DLQ。"""
    try:
        process(url_hash, payload)
    except ProcessingError as e:
        _on_failure(url_hash, payload, e.retryable, str(e))
    except Exception as e:
        # 兜底：未预期异常也按可重试处理一次，连续失败最终进 DLQ
        _on_failure(url_hash, payload, True, f"未预期错误: {e}")


def _on_failure(url_hash: str, payload: dict, retryable: bool, err: str) -> None:
    attempts = _safe_inc_retry(url_hash)
    if attempts == 0:
        # DB 侧异常时，用 payload 计数兜底，确保 MAX_RETRIES 一定生效
        attempts = _fallback_attempts(url_hash, payload)
    if retryable and attempts < MAX_RETRIES:
        retry_at = datetime.now(timezone.utc) + timedelta(seconds=_backoff_seconds(attempts))
        retry_payload = dict(payload)
        retry_payload["retry_count"] = attempts
        retry_payload["retry_at"] = retry_at.isoformat()
        ok = _safe_publish(ARTICLE_TASKS_RETRY, url_hash, retry_payload)
        if ok:
            print(f"🔁 处理失败 key={url_hash} (第{attempts}/{MAX_RETRIES}次) → 进重试队列 "
                  f"retry_at={retry_at.isoformat()}")
        else:
            # 连重试队列都写不进：直接进 DLQ，避免消息彻底丢失
            _safe_mark_dead(url_hash, err)
            _safe_to_dlq(url_hash, payload, err)
            print(f"💀 重试队列写入失败，直接进DLQ key={url_hash}: {err}")
    else:
        _safe_mark_dead(url_hash, err)
        _safe_to_dlq(url_hash, payload, err)
        print(f"💀 处理失败(已进DLQ) key={url_hash} attempts={attempts}: {err}")


def _handle(msg) -> None:
    """线程池内执行的单元：吞掉所有异常，失败处置在 _process_one 内完成。"""
    key = msg.key.decode("utf-8") if isinstance(msg.key, bytes) else msg.key
    try:
        _process_one(key, msg.value)
    except Exception as e:
        # 双重兜底：理论上 _process_one 已处理，这里仅记录，绝不让线程抛给 executor
        print(f"⚠️ _handle 未预期异常 key={key}: {e}")


# ============================ offset 连续提交 ============================
def _commit(consumer, msg) -> None:
    consumer.commit({
        TopicPartition(msg.topic, msg.partition): OffsetAndMetadata(msg.offset + 1, "")
    })


def _drain(fut) -> None:
    try:
        fut.result()
    except Exception:
        pass


# ============================ 主循环 ============================
def main() -> None:
    concurrency = max(1, int(WORKER_CONCURRENCY))
    process_timeout = float(WORKER_PROCESS_TIMEOUT)
    consumer = KafkaConsumer(
        ARTICLE_TASKS_PROCESS,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        key_deserializer=_StringDeserializer(),
        value_deserializer=_JsonDeserializer(),
        consumer_timeout_ms=1000,
    )
    executor = ThreadPoolExecutor(max_workers=concurrency)
    inflight = deque()  # (msg, future)，按入队顺序，保证连续提交

    print(f"📥 处理 Worker 已启动 (broker={KAFKA_BROKER}, topic={ARTICLE_TASKS_PROCESS}, "
          f"group={GROUP_ID}, concurrency={concurrency}, process_timeout={process_timeout}s)")
    print("   并发处理 article.tasks.process（Ctrl+C 退出）")

    try:
        while True:
            batch = consumer.poll(timeout_ms=1000)
            for _tp, records in batch.items():
                for msg in records:
                    if msg.value is None:
                        _commit(consumer, msg)
                        continue
                    fut = executor.submit(_handle, msg)
                    inflight.append((msg, fut))

            # 从队头连续收割已完成的（保证 offset 无空洞）
            while inflight and inflight[0][1].done():
                m, f = inflight.popleft()
                _drain(f)
                _commit(consumer, m)

            # 背压：达到并发上限就阻塞在队头，直到队头完成再提交
            while len(inflight) >= concurrency:
                m, f = inflight[0]
                try:
                    f.result(timeout=process_timeout)
                except FuturesTimeout:
                    continue  # 队头仍在跑（受各 stage SDK 超时保护，最终会结束）
                except Exception:
                    pass
                inflight.popleft()
                _commit(consumer, m)
    except KeyboardInterrupt:
        print("\n👋 收到中断，退出 Worker。")
    finally:
        executor.shutdown(wait=False)
        consumer.close()


if __name__ == "__main__":
    main()
