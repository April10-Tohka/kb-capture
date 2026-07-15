"""Phase 8 检索 CLI：本地直接调用检索核心（不经过 HTTP 服务）。

用法（在 python/ 目录下执行）：
  python tools/rag_cli.py ask "分库分表后怎么做跨库 Join" [--top-k 5]
  python tools/rag_cli.py search "多租户智能体" [--top-k 5] [--type summary qa]
  python tools/rag_cli.py notes [--limit 20]

依赖：qdrant-client, google-genai（与 worker 共用）；ask 需要 GEMINI_API_KEY。
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from rag.retrieve import ask, retrieve
from common.db import SessionLocal
from common.repo_notes import list_notes


def _print_hit(h: dict, i: int) -> None:
    print(f"\n[{i}] score={h['score']} type={h['chunk_type']} heading={h['heading']!r}")
    print(f"    标题: {h['title']!r}")
    if h.get("source_url"):
        print(f"    来源: {h['source_url']}")
    content = (h.get("content") or "").replace("\n", " ")
    if len(content) > 300:
        content = content[:300] + "…"
    print(f"    内容: {content}")


def cmd_ask(args: argparse.Namespace) -> None:
    res = ask(args.query, top_k=args.top_k)
    print("💡 答案：")
    print(res["answer"])
    if res["citations"]:
        print("\n📚 引用来源：")
        for i, c in enumerate(res["citations"], 1):
            tag = c.get("heading") or c.get("chunk_type") or ""
            line = f"  [{i}] 《{c.get('title')}》"
            if tag:
                line += f" - {tag}"
            if c.get("source_url"):
                line += f"\n      {c['source_url']}"
            print(line)


def cmd_search(args: argparse.Namespace) -> None:
    hits = retrieve(args.query, top_k=args.top_k, chunk_types=args.type or None)
    if not hits:
        print("未检索到相关分块。")
        return
    print(f"🔍 检索到 {len(hits)} 个相关分块：")
    for i, h in enumerate(hits, 1):
        _print_hit(h, i)


def cmd_notes(args: argparse.Namespace) -> None:
    with SessionLocal() as s:
        rows = list_notes(s, limit=args.limit)
    if not rows:
        print("notes 表为空。")
        return
    print(f"📓 最近 {len(rows)} 篇笔记：")
    for i, n in enumerate(rows, 1):
        tags = ",".join(n["tags"]) if n["tags"] else "-"
        print(
            f"  {i}. {n['title']!r}\n"
            f"     tags={tags} | feishu={n['sync_feishu_status']} "
            f"obsidian={n['sync_obsidian_status']} rag={n['rag_status']}"
        )


def main() -> None:
    ap = argparse.ArgumentParser(description="kb-capture 检索 CLI")
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("ask", help="检索并合成答案")
    a.add_argument("query")
    a.add_argument("--top-k", type=int, default=5)
    s = sub.add_parser("search", help="仅检索相关分块")
    s.add_argument("query")
    s.add_argument("--top-k", type=int, default=5)
    s.add_argument("--type", nargs="*", help="限定分块类型: summary section qa")
    n = sub.add_parser("notes", help="列出笔记")
    n.add_argument("--limit", type=int, default=20)
    args = ap.parse_args()

    if args.cmd == "ask":
        cmd_ask(args)
    elif args.cmd == "search":
        cmd_search(args)
    elif args.cmd == "notes":
        cmd_notes(args)


if __name__ == "__main__":
    main()
