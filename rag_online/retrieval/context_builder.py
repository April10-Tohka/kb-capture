"""上下文组装(见 docs/rag_online_pipeline.md §6): token 预算截断 + 同源相邻 chunk 合并 + 编号标注。

纯函数, 无第三方依赖, 便于单测。token 计数默认用字符数近似(len),
可注入 token_counter(如 Gemini count_tokens)做精确计数。
"""
from __future__ import annotations

from typing import Callable, Optional


def _default_token_counter(text: str) -> int:
    """近似 token 计数: 字符数。个人项目够用, 避免引入 tokenizer 依赖。"""
    return len(text)


def build_context(
    top_chunks: list[dict],
    token_budget: int = 4000,
    token_counter: Optional[Callable[[str], int]] = None,
) -> tuple[str, list[dict]]:
    """把 rerank 后的 top_chunks 组装成带编号的 context 文本。

    Args:
        top_chunks: 已按 rerank 分数降序的 chunk 列表, 每个 chunk 至少含
                    {point_id, text, url, title, chunk_index}
        token_budget: 上下文 token 预算, 超出则按分数顺序截断
        token_counter: token 计数函数, 默认 len(字符数近似)

    Returns:
        (context_text, cited_segments)
        - context_text: 带编号的上下文, 形如:
            [1] 来源:《标题》(url)
            正文...
        - cited_segments: 实际进入上下文的段列表(合并后), 每个含
          {index, url, title, point_id}, 供生成阶段引用映射用
    """
    if token_counter is None:
        token_counter = _default_token_counter

    # 1) token 预算截断(按 rerank 顺序逐个累加, 超预算且已有选中则停)
    selected: list[dict] = []
    used = 0
    for c in top_chunks:
        t = token_counter(c.get("text", ""))
        if selected and used + t > token_budget:
            break
        selected.append(c)
        used += t

    if not selected:
        return "", []

    # 2) 同源相邻合并: 按 url 分组, 组内按 chunk_index 排序, 连续的合并为一段
    segments = _merge_adjacent(selected)

    # 3) 编号标注(按合并后段在 selected 中的首次出现顺序)
    lines: list[str] = []
    cited: list[dict] = []
    for i, seg in enumerate(segments, start=1):
        title = seg.get("title") or "(无标题)"
        url = seg.get("url", "")
        lines.append(f"[{i}] 来源:《{title}》({url})")
        lines.append(seg["text"])
        lines.append("")
        cited.append({"index": i, "url": url, "title": title, "point_id": seg.get("point_id")})

    return "\n".join(lines).strip(), cited


def _merge_adjacent(chunks: list[dict]) -> list[dict]:
    """同 url 且 chunk_index 连续的 chunk 合并为一段, 保留首次出现顺序用于编号。

    合并段的 metadata 取该段第一个 chunk 的(point_id/title/url),
    text 为组内按 chunk_index 排序后拼接。
    """
    # 按 url 分组, 记录每个 url 首次出现的序号(用于最终排序)
    first_order: dict[str, int] = {}
    groups: dict[str, list[dict]] = {}
    for idx, c in enumerate(chunks):
        url = c.get("url", "")
        if url not in groups:
            groups[url] = []
            first_order[url] = idx
        groups[url].append(c)

    segments: list[dict] = []
    for url, group in groups.items():
        # 组内按 chunk_index 排序
        group_sorted = sorted(group, key=lambda c: c.get("chunk_index", 0))
        # 把 chunk_index 连续的合并
        merged_for_url: list[dict] = []
        for c in group_sorted:
            if merged_for_url and merged_for_url[-1].get("chunk_index") is not None \
                    and c.get("chunk_index") is not None \
                    and merged_for_url[-1]["chunk_index"] + 1 == c["chunk_index"]:
                # 相邻: 拼接 text
                merged_for_url[-1]["text"] += "\n" + c.get("text", "")
            else:
                # 不相邻或首个: 新段(深拷贝避免改原 chunk)
                merged_for_url.append({
                    "point_id": c.get("point_id"),
                    "url": url,
                    "title": c.get("title"),
                    "chunk_index": c.get("chunk_index"),
                    "text": c.get("text", ""),
                })
        segments.extend((first_order[url], seg) for seg in merged_for_url)

    # 按首次出现顺序排序
    segments.sort(key=lambda x: x[0])
    return [seg for _, seg in segments]
