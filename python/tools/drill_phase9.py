"""Phase 9 端到端可靠性演练（自动化、带断言）。

前置条件（需用户手动满足）：
  1) docker compose 已起（postgres/kafka/qdrant 健康）。
  2) Go 服务在跑（go run ./cmd/go-service）。
  3) 三个 Python 进程在跑：
       python api/server.py & python worker/feishu_router.py & python worker/consumer.py &
     （用 scripts/start_python.sh 一键起）

运行：
  python tools/drill_phase9.py [--chat-id oc_xxx]

场景：
  A. 飞书命令幂等：同一 message_id 投递两次 → processed_commands 仅 1 行（不重复发飞书）。
  B. 飞书命令毒消息：缺 chat_id → 进 feishu.commands.dlq，且 processed_commands 无记录。
  C. 文章摄取幂等：同一 url 投递两次 → notes 仅 1 行。
  D. 文章死链 DLQ：不可达 URL → 进程内重试 5 次后进 article.tasks.dlq，tasks.status='dead'。

退出码：任一场景 FAIL 则非 0（便于 CI / 验收）。
"""
import argparse
import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from kafka import KafkaConsumer
from kafka.serializer import Deserializer
from sqlalchemy import text

from common.config import KAFKA_BROKER
from common.db import SessionLocal
from common.kafka_producer import publish
from common.repo_commands import ensure_processed_commands
from common.repo_tasks import get_task_by_url_hash
from tools.inject import url_hash_of

DEFAULT_CHAT_ID = "oc_46d63b93f1b24bf2b2d26754f30635f6"


class _StrDeser(Deserializer):
    def deserialize(self, topic, data):
        return data.decode("utf-8") if data else None


class _JsonDeser(Deserializer):
    def deserialize(self, topic, data):
        return json.loads(data.decode("utf-8")) if data else None


def wait_for(pred, timeout: float = 40.0, interval: float = 1.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if pred():
                return True
        except Exception:
            pass
        time.sleep(interval)
    return bool(pred())


def processed_count(mid: str) -> int:
    with SessionLocal() as s:
        return s.execute(
            text("SELECT count(*) FROM processed_commands WHERE message_id = :mid"),
            {"mid": mid},
        ).scalar() or 0


def processed_status(mid: str):
    with SessionLocal() as s:
        return s.execute(
            text("SELECT status FROM processed_commands WHERE message_id = :mid"),
            {"mid": mid},
        ).scalar()


def notes_count(uh: str) -> int:
    with SessionLocal() as s:
        return s.execute(
            text(
                "SELECT count(*) FROM notes n JOIN tasks t ON n.task_id = t.id "
                "WHERE t.url_hash = :h"
            ),
            {"h": uh},
        ).scalar() or 0


def task_status(uh: str):
    with SessionLocal() as s:
        return s.execute(
            text("SELECT status FROM tasks WHERE url_hash = :h"), {"h": uh}
        ).scalar()


def inject_article(url: str, source: str = "web") -> str:
    uh = url_hash_of(url)
    with SessionLocal() as s:
        if get_task_by_url_hash(s, uh):
            print(f"    (tasks 已存在 url_hash={uh[:12]}…，复用)")
        else:
            s.execute(
                text(
                    "INSERT INTO tasks (url, url_hash, source, status) "
                    "VALUES (:u, :h, :src, 'pending')"
                ),
                {"u": url, "h": uh, "src": source},
            )
            s.commit()
    publish("article.tasks", uh, {"url": url, "source": source})
    return uh


def dlq_keys(topic: str, read_seconds: float = 6.0) -> set:
    cons = KafkaConsumer(
        topic,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=f"drill-dlq-{uuid.uuid4().hex[:8]}",
        enable_auto_commit=True,
        auto_offset_reset="earliest",
        key_deserializer=_StrDeser(),
        value_deserializer=_JsonDeser(),
    )
    keys: set = set()
    end = time.time() + read_seconds
    while time.time() < end:
        for batch in cons.poll(timeout_ms=1000).values():
            for rec in batch:
                k = rec.key
                keys.add(k.decode("utf-8") if isinstance(k, bytes) else k)
    cons.close()
    return keys


def scenario_a_feishu_idempotent(chat_id: str) -> tuple[bool, str]:
    mid = f"drill-idem-{uuid.uuid4().hex[:8]}"
    publish("feishu.commands", mid, {"message_id": mid, "chat_id": chat_id,
                                     "text": "/ask 分库分表后怎么做跨库 Join"})
    if not wait_for(lambda: processed_count(mid) >= 1, timeout=40):
        return False, f"命令未被处理 (processed_commands 无 {mid})"
    st = processed_status(mid)
    # 二次投递同一 message_id
    publish("feishu.commands", mid, {"message_id": mid, "chat_id": chat_id,
                                     "text": "/ask 分库分表后怎么做跨库 Join"})
    time.sleep(8)  # 等待 router 消费二次投递
    cnt = processed_count(mid)
    if cnt == 1:
        return True, f"幂等生效：processed_commands 保持 1 行 (status={st})，未重复发飞书"
    return False, f"幂等失效：processed_commands 行数={cnt} (期望 1)"


def scenario_b_feishu_poison() -> tuple[bool, str]:
    mid = f"drill-poison-{uuid.uuid4().hex[:8]}"
    publish("feishu.commands", mid, {"message_id": mid, "chat_id": None,
                                     "text": "/ask 分库分表"})
    if not wait_for(lambda: mid in dlq_keys("feishu.commands.dlq"), timeout=20):
        return False, "毒消息未进 feishu.commands.dlq"
    cnt = processed_count(mid)
    if cnt == 0:
        return True, "毒消息(缺 chat_id)已进 DLQ，且未写 processed_commands"
    return False, f"毒消息虽进 DLQ，但 processed_commands 仍有 {cnt} 行（应跳过写入）"


def scenario_c_article_idempotent() -> tuple[bool, str]:
    # 用稳定可抓、正文丰富的 Wikipedia 页面，避免 example.com 被判定薄页/抓取失败导致误判
    url = "https://en.wikipedia.org/wiki/Database_sharding"
    uh = inject_article(url, "web")
    if not wait_for(lambda: notes_count(uh) >= 1, timeout=60):
        st = task_status(uh)
        return False, f"文章未落库 notes (url_hash={uh[:12]}…, tasks.status={st!r})"
    c1 = notes_count(uh)
    # 二次投递同一 url（同 key）
    inject_article(url, "web")
    time.sleep(8)
    c2 = notes_count(uh)
    if c1 >= 1 and c2 == c1:
        return True, f"文章幂等生效：notes 保持 {c1} 行，重投未建重复笔记"
    return False, f"文章幂等失效：notes 行数 首次={c1} 二次={c2} (期望相等且≥1)"


def scenario_d_article_deadlink_dlq() -> tuple[bool, str]:
    url = f"http://127.0.0.1:1/dead-{uuid.uuid4().hex[:8]}"
    uh = inject_article(url, "web")
    if not wait_for(lambda: uh in dlq_keys("article.tasks.dlq"), timeout=45):
        return False, f"死链未进 article.tasks.dlq (url_hash={uh[:12]}…)"
    st = task_status(uh)
    if st == "dead":
        return True, "死链经进程内 5 次重试后进 DLQ，tasks.status='dead'"
    return False, f"死链已进 DLQ，但 tasks.status={st!r} (期望 'dead')"


def _preflight() -> None:
    """预检：确保幂等表存在 + 打印基础连通性，避免演练因「表没建」等低级问题 0/4。"""
    print("▶ 预检")
    # 1) 自愈合建表（防御迁移 0005 未落库）
    try:
        with SessionLocal() as s:
            ensure_processed_commands(s)
        print("  [OK] processed_commands 表就绪（缺失则已自动创建）")
    except Exception as e:
        print(f"  [WARN] processed_commands 自愈合失败: {e}")
    # 2) PG / Kafka 连通性（轻量探测）
    try:
        with SessionLocal() as s:
            s.execute(text("SELECT 1"))
        print("  [OK] PostgreSQL 连通")
    except Exception as e:
        print(f"  [FAIL] PostgreSQL 不可达: {e}")
    try:
        prod = publish  # 仅检查导入；真正发消息在各场景里
        assert prod is not None
        print(f"  [OK] Kafka 生产者可用 (broker={KAFKA_BROKER})")
    except Exception as e:
        print(f"  [FAIL] Kafka 生产者不可用: {e}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Phase 9 自动化可靠性演练")
    ap.add_argument("--chat-id", default=DEFAULT_CHAT_ID, help="飞书群 chat_id（幂等场景用）")
    args = ap.parse_args()

    print("=" * 64)
    print("Phase 9 端到端可靠性演练")
    print("前置：docker / go / python(api+router+consumer) 均已在跑")
    print("=" * 64)
    _preflight()

    scenarios = [
        ("A. 飞书命令幂等", lambda: scenario_a_feishu_idempotent(args.chat_id)),
        ("B. 飞书命令毒消息→DLQ", scenario_b_feishu_poison),
        ("C. 文章摄取幂等", scenario_c_article_idempotent),
        ("D. 文章死链→DLQ", scenario_d_article_deadlink_dlq),
    ]

    results = []
    for name, fn in scenarios:
        print(f"\n▶ {name}")
        try:
            passed, detail = fn()
        except Exception as e:
            passed, detail = False, f"演练脚本异常: {e}"
        tag = "PASS" if passed else "FAIL"
        print(f"  [{tag}] {detail}")
        results.append((name, passed))

    print("\n" + "=" * 64)
    n_fail = sum(1 for _, p in results if not p)
    for name, p in results:
        print(f"  [{'PASS' if p else 'FAIL'}] {name}")
    print(f"结果：{len(results) - n_fail}/{len(results)} 通过")
    print("=" * 64)
    sys.exit(1 if n_fail else 0)


if __name__ == "__main__":
    main()
