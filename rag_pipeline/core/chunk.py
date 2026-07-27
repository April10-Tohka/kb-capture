"""结构感知分块(见 docs §5.2): LangChain MarkdownHeaderTextSplitter + RecursiveCharacterTextSplitter,
代码块保护, 确定性 point_id(uuid5)。

纯逻辑助手(make_point_id / protect_codeblocks / restore_codeblocks)不依赖 LangChain,
便于无第三方包环境下单测; split() 懒导入 langchain_text_splitters。
"""
from __future__ import annotations

import re
import uuid
from typing import Any

# 项目固定命名空间(uuid5 第一参数), 保证同一 (url, chunk_index) → 同一 point_id, 跨重跑幂等。
NAMESPACE_UUID = uuid.UUID("a3f2c1e0-5b4d-4f8a-9c6e-1d2b3a4c5d6e")

_CODEBLOCK_RE = re.compile(r"```[^\n`]*\n.*?```", re.DOTALL)
_PLACEHOLDER_RE = re.compile(r"__CODEBLOCK_(\d+)__")


def make_point_id(url: str, chunk_index: int) -> uuid.UUID:
    """uuid5(NAMESPACE, f"{url}#{chunk_index}") — 确定性, 用于 Qdrant point_id 幂等覆盖。"""
    return uuid.uuid5(NAMESPACE_UUID, f"{url}#{chunk_index}")


def protect_codeblocks(markdown: str) -> tuple[str, dict[str, str]]:
    """把所有 ``` fenced 代码块替换为 __CODEBLOCK_N__ 占位符, 返回 (掩码后文本, {占位符: 原块})。

    保护目的: 1) 避免代码块里的 # 行被 MarkdownHeaderTextSplitter 误判为标题;
              2) 占位符无空白, RecursiveCharacterTextSplitter 不会从中间切断, 代码块保持原子。
    """
    blocks: dict[str, str] = {}

    def _repl(m: re.Match[str]) -> str:
        key = f"__CODEBLOCK_{len(blocks)}__"
        blocks[key] = m.group(0)
        return key

    masked = _CODEBLOCK_RE.sub(_repl, markdown)
    return masked, blocks


def restore_codeblocks(masked: str, blocks: dict[str, str]) -> str:
    """把占位符还原为原始代码块(用正则匹配完整占位符, 避免前缀冲突)。"""
    return _PLACEHOLDER_RE.sub(lambda m: blocks.get(m.group(0), m.group(0)), masked)


def split(
    url: str, markdown: str, chunk_size: int = 500, chunk_overlap: int = 75
) -> list[dict[str, Any]]:
    """对 markdown 做结构感知分块, 返回 chunk 列表。

    每个 chunk: {point_id(str), text, section_path, chunk_index, token_count}
    步骤: 代码块保护 → MarkdownHeader 切 section → Recursive 切超长 section → 还原代码块。
    chunk_size/overlap 以字符数计(近似 token; 设计建议用 embedding tokenizer, 个人项目用字符足够)。
    """
    if not markdown or not markdown.strip():
        return []

    from langchain_text_splitters import (  # 懒导入: 单测 protect/restore/point_id 无需装包
        MarkdownHeaderTextSplitter,
        RecursiveCharacterTextSplitter,
    )

    masked, blocks = protect_codeblocks(markdown)

    md_splitter = MarkdownHeaderTextSplitter(
        headers_to_split_on=[("#", "h1"), ("##", "h2"), ("###", "h3")],
        strip_headers=False,
    )
    sections = md_splitter.split_text(masked)

    rec_splitter = RecursiveCharacterTextSplitter(
        chunk_size=chunk_size, chunk_overlap=chunk_overlap
    )

    chunks: list[dict[str, Any]] = []
    idx = 0
    for sec in sections:
        # section_path: 按 h1>h2>h3 拼接
        meta_vals = [v for v in sec.metadata.values() if v]
        section_path = " > ".join(meta_vals) if meta_vals else ""
        # 仍为掩码态: 占位符无空白, Recursive 不会切断代码块
        parts = rec_splitter.split_text(sec.page_content)
        for p in parts:
            text = restore_codeblocks(p, blocks)
            if not text.strip():
                continue
            chunks.append(
                {
                    "point_id": str(make_point_id(url, idx)),
                    "text": text,
                    "section_path": section_path,
                    "chunk_index": idx,
                    "token_count": len(text),
                }
            )
            idx += 1
    return chunks
