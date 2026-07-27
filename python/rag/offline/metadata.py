"""节点 7b — 元数据增强（复用笔记级字段，不额外调 LLM）。

原 f_rag 只把笔记级 ai_summary 当一个 summary 分块，无分块级摘要/关键词。
这里明确：分块元数据 = 笔记级 title + tags + source_url + 由 heading/tags 派生的 keywords。
不调用 LLM 做 per-chunk 摘要，控制成本（与对齐结论一致）。

每个 chunk 增补：title / source_url / tags / keywords。
"""
def enrich_metadata(chunks: list, note: dict) -> list:
    """把笔记级元数据挂到每个 chunk 上，并派生 keywords（tags + heading）。"""
    title = note.get("title", "") or ""
    source_url = note.get("source_url", "") or note.get("url", "") or ""
    tags = note.get("tags", []) or []

    for c in chunks:
        heading = c.get("heading", "") or ""
        # 关键词 = 笔记标签 ∪ 分块标题（去重，保持顺序）
        keywords = list(tags)
        if heading and heading not in keywords:
            keywords.append(heading)
        c["metadata"] = {
            "title": title,
            "source_url": source_url,
            "tags": tags,
            "keywords": keywords,
        }
    return chunks
