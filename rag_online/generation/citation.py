"""引用编号映射(见 docs/rag_online_pipeline.md §7)。

从答案文本中提取 [n] 编号, 去重排序后映射回 cited_segments 的 {url, title}。
纯函数, 仅依赖标准库(re), 便于单测。
"""
from __future__ import annotations

import re
from typing import Any

# 匹配 [1] [12] 这类引用编号(不匹配 [1][2] 中的第二个? 实际会都匹配)
_CITATION_RE = re.compile(r"\[(\d+)\]")


def map_citations(answer: str, cited_segments: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """从 answer 提取出现的 [n] 编号, 映射回 cited_segments。

    Args:
        answer: 生成模型输出的答案文本(含 [n] 引用)
        cited_segments: build_context 返回的段列表, 每个含 {index, url, title, point_id}

    Returns:
        去重且按编号升序的引用列表: [{"index":1,"url":"...","title":"..."}]
        只返回答案中实际出现的编号; cited_segments 里未被引用的不返回
    """
    if not answer:
        return []

    # 提取答案中出现的所有编号(字符串→int, 去重)
    found = set()
    for m in _CITATION_RE.finditer(answer):
        found.add(int(m.group(1)))

    if not found:
        return []

    # 映射回 cited_segments
    seg_by_index = {seg["index"]: seg for seg in cited_segments}
    result = []
    for idx in sorted(found):
        seg = seg_by_index.get(idx)
        if seg:
            result.append({
                "index": idx,
                "url": seg.get("url", ""),
                "title": seg.get("title", ""),
            })
    return result
