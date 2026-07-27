"""chunk 元数据组装 + 内容 hash(见 docs §5.2 / §5.5)。仅依赖标准库, 便于单测。"""
from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from typing import Any, Optional

_WHITESPACE_RE = re.compile(r"\s+")


def normalize_for_hash(markdown: str) -> str:
    """归一化(去多余空白)后用于内容 hash 比对, 避免"仅空白变化"触发重抓。"""
    return _WHITESPACE_RE.sub(" ", markdown).strip()


def content_hash(markdown: str) -> str:
    """对归一化后的 markdown 做 sha256, 作为内容级去重键。"""
    return hashlib.sha256(normalize_for_hash(markdown).encode("utf-8")).hexdigest()


def build_chunk_payload(
    *,
    url: str,
    chunk: dict[str, Any],
    chunk_count: int,
    title: Optional[str],
    lang: Optional[str],
    published_time: Optional[str],
    crawl_time: Optional[datetime] = None,
    content_hash_str: str,
    source_type: str = "tech_blog",
) -> dict[str, Any]:
    """组装写入 Qdrant 的 chunk payload(见 docs §5.5)。"""
    return {
        "url": url,
        "title": title,
        "section_path": chunk.get("section_path"),
        "published_time": published_time,
        "crawl_time": (crawl_time or datetime.now(timezone.utc)).isoformat(),
        "lang": lang,
        "content_hash": content_hash_str,
        "chunk_index": chunk.get("chunk_index"),
        "chunk_count": chunk_count,
        "source_type": source_type,
        "text": chunk.get("text"),
    }
