"""上下文拼装与引用构建。

编号约定：hits 的顺序即 [1][2]… 编号；本模块产出的 citations 列表顺序必须与
format_context 的编号严格一致，因为飞书端（Go renderRAGAnswer）按列表下标渲染
「[i] 《title》 url」。任何重排后都不得打乱这两者的对应关系。
"""


def format_context(hits, max_chars: int = 900) -> str:
    lines = []
    for i, h in enumerate(hits, 1):
        title = h.get("title") or "(无标题)"
        heading = h.get("heading") or ""
        content = (h.get("content") or "").strip().replace("\n", " ")
        if len(content) > max_chars:
            content = content[:max_chars] + "…"
        head = f"[{i}] 《{title}》"
        if heading:
            head += f" - {heading}"
        lines.append(head + "\n" + content)
    return "\n\n".join(lines)


def build_citations(hits) -> list:
    return [
        {
            "title": h.get("title"),
            "source_url": h.get("source_url"),
            "chunk_type": h.get("chunk_type"),
            "heading": h.get("heading", ""),
            "score": h.get("score"),
        }
        for h in hits
    ]
