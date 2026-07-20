"""Kafka 注入工具：向 article.tasks 注入构造好的文章任务，省去真实抓取。

用法：
  # 注入一条文章任务（模拟 Go outbox 入队：先写 tasks 行，再发 article.tasks）
  python tools/inject.py article --url "https://example.com/some-post" --source web

说明：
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
    p = argparse.ArgumentParser(description="Kafka 文章任务注入工具")
    sub = p.add_subparsers(dest="kind", required=True)

    a = sub.add_parser("article", help="注入文章任务到 article.tasks")
    a.add_argument("--url", required=True, help="文章 URL")
    a.add_argument("--source", default="web", help="来源(web/wechat/x)")
    a.set_defaults(func=cmd_article)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
