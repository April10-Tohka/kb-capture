"""article.md 渲染(见 docs/temp.md §3 V1): KnowledgeArticle + 原文全文 → 个人学习笔记 Markdown。

原则(见 docs/temp.md §4):
  - 顶部 YAML front matter(schema_version + article_id), 程序可控、可被脚本解析。
  - 上半部分是"AI 知识整理"(AI 对文章的理解, 非作者原文)。
  - 下半部分 "# 原文全文" 是收藏时抓取的原文, 与 AI 整理严格用 --- 分隔。

render_article_md 纯逻辑, 无 IO, 便于单测。strip_front_matter 供分块前去掉 YAML(避免把 front matter 当正文嵌进去)。
"""
from __future__ import annotations

import re
from typing import Optional

from .article import KnowledgeArticle

_SCHEMA_VERSION = 1
_FRONT_MATTER_RE = re.compile(r"^---\n.*?\n---\n?", re.DOTALL)


def render_article_md(
    *,
    article: KnowledgeArticle,
    original_markdown: str,
    url: str,
    article_id: str,
    saved_at: str,
    source_type: str,
    author: Optional[str] = None,
    published_at: Optional[str] = None,
) -> str:
    title = article.title or "(无标题)"
    author_disp = author or "未知"
    pub_disp = published_at or "未知"
    concepts = "\n".join(f"- {c}" for c in article.concepts) or "- (无)"
    tags = " ".join(f"`{t}`" for t in article.tags) or "`(无)`"

    blocks: list[str] = [
        "---",
        f"schema_version: {_SCHEMA_VERSION}",
        f"article_id: {article_id}",
        "---",
        "",
        f"# {title}",
        "",
        f"> **作者**：{author_disp}",
        f"> **发布时间**：{pub_disp}",
        f"> **收藏时间**：{saved_at}",
        f"> **原文**：{url}",
        "",
        "## AI 摘要",
        "",
        article.summary or "(无)",
        "",
        "## 核心知识点",
        "",
        concepts,
        "",
        "## 技术标签",
        "",
        tags,
        "",
        "## 知识整理",
        "",
        article.knowledge_notes or "(无)",
        "",
        "## 我的资料信息",
        "",
        f"- Category: {article.category}",
        f"- Tags: {', '.join(article.tags) if article.tags else '(无)'}",
        f"- 来源: {source_type}",
        "",
        "---",
        "",
        "# 原文全文",
        "",
        "> 以下内容为收藏时抓取并清洗后的原文。",
        "",
        original_markdown or "",
        "",
    ]
    return "\n".join(blocks)


def strip_front_matter(md: str) -> str:
    """去掉顶部 YAML front matter(若有), 返回纯正文, 便于分块。"""
    return _FRONT_MATTER_RE.sub("", md, count=1)
