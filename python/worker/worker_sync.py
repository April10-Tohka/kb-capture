"""Phase 10 / Q3 — 同步补偿消费者（Synchronization compensator consumer）。

消费 article.sync（Go compensate 周期性扫描 notes 中 sync_*_status='failed' 后发出），
按 SyncEvent 重新推飞书知识库 / 写 Obsidian，并回写 notes 的同步状态。

补偿链路闭环：
  Go compensate(扫 failed → 发 article.sync → 翻 failed→pending)
    → 本进程消费 article.sync → 重推飞书/Obsidian → 回写 success/failed
    → 若仍 failed，下一轮 compensate 再次发 article.sync 重试（重推幂等）

同步重试上限（防止「总是失败」的 note 无限循环）：
  - 每次重推失败，对应 sync_*_attempts += 1；
  - 达 MAX_SYNC_ATTEMPTS(5) 仍失败 → 置 sync_*_status='dead' 并生产到 notes.sync.dlq；
  - notes.sync.dlq 暂无消费者（人工 / AKHQ 查看），compensate 只扫 failed 故 dead 不再被重投。

提交语义（对齐 worker_retry）：逐条消费、逐条提交 offset（TopicPartition + OffsetAndMetadata），
睡眠仅作节流，不靠「不提交」触发重投。重推复用 process.py 的 Stage D/E 逻辑
（push_to_feishu / write_obsidian；未配置返回 None 也视为 success，与 process.py 一致）。

运行：python worker/worker_sync.py   （脚本自动把 python/ 加入 sys.path）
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
from common.db import SessionLocal
from common.repo_notes import (
    get_note_by_id,
    update_sync_by_note_id,
    increment_sync_feishu_attempt,
    increment_sync_obsidian_attempt,
)
from common.kafka_producer import publish
from worker.stages.d_push_feishu import push_to_feishu
from worker.stages.e_write_obsidian import write_obsidian

SYNC_TOPIC = "article.sync"
SYNC_DLQ_TOPIC = "notes.sync.dlq"
GROUP_ID = "article-sync"
MAX_SYNC_ATTEMPTS = 5


class _StringDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return data.decode("utf-8") if data else None


class _JsonDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return json.loads(data.decode("utf-8")) if data else None


def _decode_key(key):
    return key.decode("utf-8") if isinstance(key, bytes) else key


def _commit_one(consumer, msg) -> None:
    consumer.commit({
        TopicPartition(msg.topic, msg.partition): OffsetAndMetadata(msg.offset + 1, "")
    })


def _to_sync_dlq(note_id: str, target: str, err: str, attempts: int) -> None:
    """把同步死信写入 notes.sync.dlq（该 topic 暂无消费者，人工 / AKHQ 查看）。"""
    payload = {
        "note_id": note_id,
        "target": target,
        "attempts": attempts,
        "error": err,
        "ts": datetime.now(timezone.utc).isoformat(),
    }
    try:
        publish(SYNC_DLQ_TOPIC, note_id, payload)
    except Exception as e:
        # DLQ 自身写失败不应阻塞主流程，仅告警
        print(f"⚠️ 写 {SYNC_DLQ_TOPIC} 失败 note={note_id} target={target}: {e}")


def _resync_feishu(session, note: dict) -> None:
    """重推飞书。成功置 success；失败递增尝试次数，达上限置 dead 并进 DLQ。"""
    note_id = note["id"]
    try:
        feishu_url = push_to_feishu(note["title"], note["markdown"])
        # 与 process.py 一致：未配置(返 None)也视为 success
        increment_sync_feishu_attempt(session, note_id)
        update_sync_by_note_id(session, note_id, feishu_url=feishu_url, sync_feishu_status="success")
        session.commit()
        print(f"✅ 重推飞书成功 note={note_id} (url={feishu_url})")
    except Exception as e:
        attempts = increment_sync_feishu_attempt(session, note_id)
        if attempts >= MAX_SYNC_ATTEMPTS:
            update_sync_by_note_id(session, note_id, sync_feishu_status="dead")
            session.commit()
            _to_sync_dlq(note_id, "feishu", str(e), attempts)
            print(f"💀 重推飞书达上限 note={note_id} attempts={attempts} → dead + 进 {SYNC_DLQ_TOPIC}")
        else:
            update_sync_by_note_id(session, note_id, sync_feishu_status="failed")
            session.commit()
            print(f"🔁 重推飞书失败 note={note_id} (第{attempts}/{MAX_SYNC_ATTEMPTS}次) → failed，等待补偿重投")


def _resync_obsidian(session, note: dict) -> None:
    """重推 Obsidian。成功置 success；失败递增尝试次数，达上限置 dead 并进 DLQ。"""
    note_id = note["id"]
    try:
        obs_path = write_obsidian(note["title"], note["markdown"], note["tags"], note["source_url"], "web")
        increment_sync_obsidian_attempt(session, note_id)
        update_sync_by_note_id(session, note_id, obsidian_path=obs_path, sync_obsidian_status="success")
        session.commit()
        print(f"✅ 重推 Obsidian 成功 note={note_id} (path={obs_path})")
    except Exception as e:
        attempts = increment_sync_obsidian_attempt(session, note_id)
        if attempts >= MAX_SYNC_ATTEMPTS:
            update_sync_by_note_id(session, note_id, sync_obsidian_status="dead")
            session.commit()
            _to_sync_dlq(note_id, "obsidian", str(e), attempts)
            print(f"💀 重推 Obsidian 达上限 note={note_id} attempts={attempts} → dead + 进 {SYNC_DLQ_TOPIC}")
        else:
            update_sync_by_note_id(session, note_id, sync_obsidian_status="failed")
            session.commit()
            print(f"🔁 重推 Obsidian 失败 note={note_id} (第{attempts}/{MAX_SYNC_ATTEMPTS}次) → failed，等待补偿重投")


def _handle(event: dict) -> None:
    note_id = event.get("note_id")
    if not note_id:
        print("⚠️ article.sync 事件缺 note_id，跳过")
        return
    re_feishu = bool(event.get("re_sync_feishu", False))
    re_obsidian = bool(event.get("re_sync_obsidian", False))
    if not re_feishu and not re_obsidian:
        print(f"⚠️ article.sync 事件无可重推目标 note={note_id}，跳过")
        return

    with SessionLocal() as session:
        note = get_note_by_id(session, note_id)
        if note is None:
            print(f"⚠️ note {note_id} 不存在，跳过")
            return
        if re_feishu:
            _resync_feishu(session, note)
        if re_obsidian:
            _resync_obsidian(session, note)


def main() -> None:
    consumer = KafkaConsumer(
        SYNC_TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        key_deserializer=_StringDeserializer(),
        value_deserializer=_JsonDeserializer(),
        consumer_timeout_ms=1000,
        max_poll_records=1,
    )
    print(f"📥 同步补偿 Worker 已启动 (broker={KAFKA_BROKER}, topic={SYNC_TOPIC}, group={GROUP_ID})")
    print(f"   按 SyncEvent 重推飞书/Obsidian；达 {MAX_SYNC_ATTEMPTS} 次置 dead 并进 {SYNC_DLQ_TOPIC}（Ctrl+C 退出）")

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
                    try:
                        _handle(msg.value)
                    except Exception as e:
                        # 意外错误（毒消息 / 结构异常）：进 DLQ 并跳过，避免阻塞 topic
                        print(f"❌ 处理 article.sync 意外失败 key={key}: {e}")
                        _to_sync_dlq(key or "", "unknown", str(e), -1)
                    _commit_one(consumer, msg)
    except KeyboardInterrupt:
        print("\n👋 收到中断，退出同步补偿 Worker。")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
