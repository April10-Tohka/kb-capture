"""@机器人 RAG 消费者（飞书问答链路 Python 端）。

消费 feishu.rag（Go 通过 outbox/relay 投递）→ 调 rag/retrieve.ask 生成答案 →
把结果发回 feishu.rag.results（Go 结果消费者 patch 飞书消息）。

ask() 现委托 rag.online.pipeline.RAGPipeline（Hybrid 检索 + Cross-encoder 重排 +
意图 Router），本消费者只负责 Kafka 收发与重试，不感知内部检索实现。

失败处理：ask 异常 → 重投 feishu.rag（payload 带 attempts+1）；超 MAX_RAG_ATTEMPTS 次
→ 发 {status:'failed'} 让 Go 兜底 patch 失败文案。逐条提交 offset（对齐 worker_sync 语义）。

运行：python worker/worker_rag.py   （脚本自动把 python/ 加入 sys.path）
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
from common.topics import FEISHU_RAG, FEISHU_RAG_RESULTS
from rag.retrieve import ask

GROUP_ID = "feishu-rag"
MAX_RAG_ATTEMPTS = 3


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


def _handle(event: dict) -> None:
    qid = event.get("rag_question_id")
    question = event.get("question")
    chat_id = event.get("chat_id")
    attempts = int(event.get("attempts", 0))
    if not qid or not question:
        print(f"⚠️ feishu.rag 事件缺字段，跳过: {event}")
        return

    try:
        result = ask(question, top_k=5)
        payload = {
            "rag_question_id": qid,
            "answer": result.get("answer", ""),
            "citations": result.get("citations", []),
            "status": "ok",
        }
        publish(FEISHU_RAG_RESULTS, qid, payload)
        print(f"✅ RAG 生成完成 qid={qid}")
    except Exception as e:
        attempts += 1
        if attempts >= MAX_RAG_ATTEMPTS:
            # 达上限：发失败，让 Go 兜底 patch 失败文案
            publish(FEISHU_RAG_RESULTS, qid, {"rag_question_id": qid, "status": "failed"})
            print(f"💀 RAG 生成失败达上限 qid={qid} attempts={attempts} → 发 failed")
        else:
            # 未达上限：重投 feishu.rag（带 attempts，同 key 幂等去重）
            publish(FEISHU_RAG, qid, {
                "rag_question_id": qid,
                "question": question,
                "chat_id": chat_id,
                "attempts": attempts,
            })
            print(f"🔁 RAG 生成失败 qid={qid} (第{attempts}/{MAX_RAG_ATTEMPTS}次) → 重投 feishu.rag")


def main() -> None:
    consumer = KafkaConsumer(
        FEISHU_RAG,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        key_deserializer=_StringDeserializer(),
        value_deserializer=_JsonDeserializer(),
        consumer_timeout_ms=1000,
        max_poll_records=1,
    )
    print(f"📥 RAG Worker 已启动 (broker={KAFKA_BROKER}, topic={FEISHU_RAG}, group={GROUP_ID})")
    print(f"   消费 → 调 rag/retrieve.ask → 发 {FEISHU_RAG_RESULTS}；失败重投上限 {MAX_RAG_ATTEMPTS} 次（Ctrl+C 退出）")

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
                        # 意外错误（毒消息 / 结构异常）：发 failed 兜底并跳过，避免阻塞 topic
                        print(f"❌ 处理 feishu.rag 意外失败 key={key}: {e}")
                        try:
                            publish(FEISHU_RAG_RESULTS, key or "", {"rag_question_id": key or "", "status": "failed"})
                        except Exception:
                            pass
                    _commit_one(consumer, msg)
    except KeyboardInterrupt:
        print("\n👋 收到中断，退出 RAG Worker。")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
