"""Phase 9 演练注入工具：向 Kafka 主题注入构造好的消息，省去飞书 UI / 真实抓取。

用法：
  # 注入一条飞书命令（正常）
  python tools/inject.py command --message-id MID --chat-id CID --text "/ask 分库分表后怎么做跨库 Join"

  # 注入一条飞书命令（毒消息：缺 chat_id，应进 DLQ）
  python tools/inject.py command --message-id MID --text "/ask 分库分表"

  # 注入一条文章任务（模拟 Go outbox 入队：先写 tasks 行，再发 article.tasks）
  python tools/inject.py article --url "https://example.com/some-post" --source web

说明：
  - feishu.commands 的 key/payload.message_id 用同一值（即飞书消息 id，天然幂等主键）。
  - article.tasks 的 key = url 的 sha256 hex（与 Go relay 的 key 一致），value = {url, source}。
  - 文章注入会先在 tasks 表插入一行（status='pending'），等价于 Go 端 outbox 落库后再 relay 到 Kafka。
"""
import argparse
import hashlib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import text

from common.config import KAFKA_BROKER
from common.db import SessionLocal
from common.kafka_producer import publish
from common.repo_tasks import get_task_by_url_hash


def url_hash_of(url: str) -> str:
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def cmd_command(args) -> None:
    payload = {
        "message_id": args.message_id,
        "chat_id": args.chat_id,
        "text": args.text,
    }
    publish("feishu.commands", args.message_id, payload)
    print(
        f"→ published feishu.commands  message_id={args.message_id} "
        f"chat_id={args.chat_id}"
    )


def cmd_article(args) -> None:
    uh = url_hash_of(args.url)
    with SessionLocal() as s:
        if get_task_by_url_hash(s, uh):
            print(f"⚠️ tasks 已存在 url_hash={uh}，复用现有行（不再插入）")
        else:
            s.execute(
                text(
                    "INSERT INTO tasks (url, url_hash, source, status) "
                    "VALUES (:u, :h, :src, 'pending')"
                ),
                {"u": args.url, "h": uh, "src": args.source},
            )
            s.commit()
            print(f"✓ inserted tasks  url_hash={uh}")
    payload = {"url": args.url, "source": args.source}
    publish("article.tasks", uh, payload)
    print(f"→ published article.tasks  key={uh}  url={args.url}")


def main() -> None:
    p = argparse.ArgumentParser(description="Phase 9 演练注入工具")
    sub = p.add_subparsers(dest="kind", required=True)

    c = sub.add_parser("command", help="注入飞书命令到 feishu.commands")
    c.add_argument("--message-id", required=True, help="幂等主键(=飞书消息 id)")
    c.add_argument("--chat-id", default=None, help="飞书 chat_id；留空则模拟毒消息")
    c.add_argument("--text", required=True, help="命令文本，如 /ask 问题")
    c.set_defaults(func=cmd_command)

    a = sub.add_parser("article", help="注入文章任务到 article.tasks")
    a.add_argument("--url", required=True, help="文章 URL")
    a.add_argument("--source", default="web", help="来源(web/wechat/x)")
    a.set_defaults(func=cmd_article)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
