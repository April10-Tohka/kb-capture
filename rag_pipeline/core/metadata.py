"""chunk 元数据组装 + 内容 hash(见 docs §5.2 / §5.5) + Article Asset metadata.json(见 docs/temp.md §11)。

仅依赖标准库, 便于单测。
"""
from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from typing import Any, Optional

from .article import KnowledgeArticle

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
    source_type: str = "blog",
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


def build_metadata_json(
    *,
    article_id: str,
    url: str,
    final_url: str,
    source_type: str,
    content_hash: str,
    article: KnowledgeArticle,
    model: str,
    saved_at: str,
    saved_from: str = "feishu",
    author: Optional[str] = None,
    published_at: Optional[str] = None,
    language: Optional[str] = None,
    snapshot_html_rel: str = "snapshot/raw.html",
    snapshot_meta_rel: str = "snapshot/meta.json",
) -> dict[str, Any]:
    """组装 Article Asset 的 metadata.json(见 docs/temp.md §11)。

    五段: source / content / ai / collection / snapshot。ai 段由 KnowledgeArticle.ai_block(model) 产出。
    content.content_hash 使用与 url_state 一致的原始 sha256 hex(不额外加 "sha256:" 前缀, 保持可交叉比对)。
    snapshot 段用相对路径(相对 article 目录), 对应 article_store 落盘约定。
    """
    return {
        "schema_version": 1,
        "article_id": article_id,
        "source": {
            "url": url,
            "source_type": source_type,
            "final_url": final_url,
        },
        "content": {
            "title": article.title,
            "author": author,
            "published_at": published_at,
            "language": language,
            "content_hash": content_hash,
        },
        "ai": article.ai_block(model),
        "collection": {
            "saved_at": saved_at,
            "saved_from": saved_from,
        },
        "snapshot": {
            "path": snapshot_html_rel,
            "meta_path": snapshot_meta_rel,
        },
    }
