"""Qdrant 向量库巡检工具 (Phase 7/8 调试用)。

用法（在 python/ 目录下执行）：
  python tools/inspect_qdrant.py info                              # 集合统计
  python tools/inspect_qdrant.py points [--note-id ID] [--limit N]  # 列出点 payload
  python tools/inspect_qdrant.py search "查询文本" [--top-k 5]       # 相似度检索（需 GEMINI_API_KEY）

依赖：qdrant-client, google-genai（与 worker 共用）。
"""
import argparse

from qdrant_client import QdrantClient, models

from common.config import (
    QDRANT_HOST,
    QDRANT_PORT,
    GEMINI_API_KEY,
    EMBEDDING_MODEL,
    EMBEDDING_DIM,
)

COLLECTION = "kb_notes"


def client() -> QdrantClient:
    return QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)


def _print_vectors(vp) -> None:
    if vp is None:
        print("  向量: (无)")
    elif isinstance(vp, dict):
        for name, v in vp.items():
            print(f"  向量 [{name or 'default'}]: size={v.size} distance={v.distance}")
    else:
        print(f"  向量: size={vp.size} distance={vp.distance}")


def cmd_info(c: QdrantClient) -> None:
    if not c.collection_exists(COLLECTION):
        print(f"⚠️ 集合 {COLLECTION} 不存在（尚未跑过 RAG 向量化）")
        return
    info = c.get_collection(COLLECTION)
    print(f"集合: {COLLECTION}")
    print(f"  状态: {info.status}")
    print(f"  向量点数(approx): {info.points_count}")
    _print_vectors(info.config.params.vectors)
    print(f"  精确点数: {c.count(COLLECTION).count}")


def cmd_points(c: QdrantClient, note_id: str | None, limit: int) -> None:
    filt = None
    if note_id:
        filt = models.Filter(
            must=[
                models.FieldCondition(
                    key="note_id", match=models.MatchValue(value=note_id)
                )
            ]
        )
    printed = 0
    next_off = None
    while printed < limit:
        points, next_off = c.scroll(
            COLLECTION,
            scroll_filter=filt,
            limit=min(limit - printed, 100),
            offset=next_off,
            with_payload=True,
            with_vectors=False,
        )
        if not points:
            break
        for p in points:
            pl = p.payload or {}
            content = (pl.get("content") or "").replace("\n", " ")
            content = content[:120] + "…" if len(content) > 120 else content
            print(f"• id={p.id}")
            print(f"    note_id={pl.get('note_id')} task_id={pl.get('task_id')}")
            print(f"    type={pl.get('chunk_type')} heading={pl.get('heading')!r}")
            print(f"    title={pl.get('title')!r} tags={pl.get('tags')}")
            print(f"    content: {content}")
        printed += len(points)
        if next_off is None:
            break
    print(f"\n共打印 {printed} 个点（limit={limit} 时可能截断）。")


def cmd_search(c: QdrantClient, query: str, top_k: int) -> None:
    if not GEMINI_API_KEY:
        print("⚠️ GEMINI_API_KEY 未配置，无法对查询文本做 embedding。")
        return
    from google import genai
    from google.genai import types

    gc = genai.Client(api_key=GEMINI_API_KEY)
    resp = gc.models.embed_content(
        model=EMBEDDING_MODEL,
        contents=[query],
        config=types.EmbedContentConfig(
            task_type="RETRIEVAL_QUERY",
            output_dimensionality=EMBEDDING_DIM,
        ),
    )
    qvec = resp.embeddings[0].values
    hits = c.search(COLLECTION, qvec, limit=top_k, with_payload=True)
    print(f"查询: {query!r}  →  top-{top_k} 命中:")
    for i, h in enumerate(hits, 1):
        pl = h.payload or {}
        content = (pl.get("content") or "").replace("\n", " ")
        content = content[:120] + "…" if len(content) > 120 else content
        print(f"{i}. score={h.score:.4f} type={pl.get('chunk_type')} heading={pl.get('heading')!r}")
        print(f"   title={pl.get('title')!r}")
        print(f"   {content}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Qdrant 巡检工具")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("info", help="集合统计")
    pp = sub.add_parser("points", help="列出点 payload")
    pp.add_argument("--note-id", default=None)
    pp.add_argument("--limit", type=int, default=20)
    ps = sub.add_parser("search", help="相似度检索")
    ps.add_argument("query")
    ps.add_argument("--top-k", type=int, default=5)
    args = ap.parse_args()

    c = client()
    if args.cmd == "info":
        cmd_info(c)
    elif args.cmd == "points":
        cmd_points(c, args.note_id, args.limit)
    elif args.cmd == "search":
        cmd_search(c, args.query, args.top_k)


if __name__ == "__main__":
    main()
