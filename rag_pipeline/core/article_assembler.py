"""Article Asset 编排(纯逻辑 + 落盘, 不含 DB/Kafka): 见 docs/temp.md §16/§18。

把 rag.article.ready 的 value 转换为本地 Article Asset:
  raw.html+meta → 迁到 article/snapshot/ → 渲染 article.md → 写 metadata.json → 分块 → 返回 rag.chunk.ready 的 value。

本模块只依赖标准库 + 项目内纯逻辑模块(不 import config), 因此可在无重依赖环境下单测。
真实 Kafka/DB 交互在 services/article_service.py 的 ArticleService 里。
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from . import chunk as chunk_mod
from . import source_type as source_type_mod
from .article import ArticleGenerator, ArticleInput
from .article_writer import render_article_md, strip_front_matter
from .metadata import build_metadata_json
from . import ulid_util
from ..storage import article_store

logger = logging.getLogger(__name__)

CHUNK_SIZE = 500
CHUNK_OVERLAP = 75
_DEFAULT_CHUNK_FN: Callable[[str, str, int, int], list[dict[str, Any]]] = chunk_mod.split


def assemble_asset(
    value: dict,
    *,
    library_dir: str,
    generator: ArticleGenerator,
    saved_from: str = "feishu",
    chunk_fn: Callable[[str, str, int, int], list[dict[str, Any]]] = _DEFAULT_CHUNK_FN,
) -> tuple[str, dict[str, Any]]:
    """生成 AI 知识整理 → 写 Article Asset → 分块。返回 (article_id, rag.chunk.ready 的 value)。

    chunk_fn 可注入, 便于无 langchain 环境下单测(默认用 core/chunk.py.split)。

    步骤:
      1. 构造 ArticleInput → generator.generate → KnowledgeArticle
      2. 生成 article_id(ULID) → 建 Article Asset 目录
      3. 迁移 snapshot(raw.html + meta.json) 从 data/raw → article/snapshot/
      4. render_article_md → 写 article.md
      5. build_metadata_json → 写 metadata.json
      6. 去掉 front matter 后对正文分块 → 组装 rag.chunk.ready value
    """
    url = value["url"]
    markdown = value.get("markdown") or ""
    title = value.get("title")
    author = value.get("author")
    language = value.get("lang")
    published_at = value.get("published_time")
    content_hash = value.get("content_hash", "")
    final_url = value.get("final_url") or url
    raw_html_path = value.get("raw_html_path")

    article_input = ArticleInput(
        url=url, content=markdown, title=title, author=author,
        published_at=published_at, language=language,
    )
    ka = generator.generate(article_input)

    article_id = ulid_util.new_article_id()
    article_store.create_article_dir(library_dir, article_id)

    # 迁移 snapshot: data/raw/{hash}.html + .meta.json → article/snapshot/
    if raw_html_path:
        src_html = Path(raw_html_path)
        if src_html.exists():
            src_meta = src_html.with_suffix(".meta.json")
            if src_meta.exists():
                article_store.migrate_snapshot(
                    library_dir=library_dir, article_id=article_id,
                    src_raw_html=src_html, src_meta_json=src_meta,
                )
            else:
                logger.warning("raw meta.json missing, skip snapshot migrate",
                               extra={"url": url, "raw_html_path": raw_html_path})

    saved_at = datetime.now(timezone.utc).isoformat()
    src_type = source_type_mod.detect_source_type(url)

    md = render_article_md(
        article=ka, original_markdown=markdown, url=url, article_id=article_id,
        saved_at=saved_at, source_type=src_type, author=author, published_at=published_at,
    )
    article_store.write_article_md(library_dir, article_id, md)

    metadata = build_metadata_json(
        article_id=article_id, url=url, final_url=final_url, source_type=src_type,
        content_hash=content_hash, article=ka, model=generator.model,
        saved_at=saved_at, saved_from=saved_from,
        author=author, published_at=published_at, language=language,
    )
    article_store.write_metadata_json(library_dir, article_id, metadata)

    # 分块: 去掉 YAML front matter 再切, 避免把 front matter 当正文嵌入
    body = strip_front_matter(md)
    chunks = chunk_fn(url, body, CHUNK_SIZE, CHUNK_OVERLAP)
    chunk_value: dict[str, Any] = {"url": url, "chunks": chunks, "content_hash": content_hash}
    return article_id, chunk_value
