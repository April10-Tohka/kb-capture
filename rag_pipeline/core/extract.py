"""正文提取(见 docs §5.2 + docs/temp.md §6): trafilatura → Markdown 为主, readability-lxml 兜底。

返回 {markdown, title, author, lang, published_time}。trafilatura/readability 懒导入。
语言检测用简单 CJK 占比启发(个人项目足够, 避免引入 langdetect)。
"""
from __future__ import annotations

import logging
import re
from typing import Optional

logger = logging.getLogger(__name__)

_TAG_RE = re.compile(r"<[^>]+>")


def detect_lang(text: str) -> Optional[str]:
    """CJK 占比 > 15% 判为 zh, 否则 en; 空文本返回 None。"""
    if not text:
        return None
    cjk = sum(
        1
        for c in text
        if "\u4e00" <= c <= "\u9fff" or "\u3040" <= c <= "\u30ff" or "\uac00" <= c <= "\ud7af"
    )
    return "zh" if cjk / max(len(text), 1) > 0.15 else "en"


def _strip_tags(html: str) -> str:
    """readability 兜底时把 summary HTML 粗略转纯文本(丢失结构, 仅作降级)。"""
    text = _TAG_RE.sub("", html)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


def extract(html: str) -> Optional[dict]:
    """从 HTML 提取正文 Markdown + 元信息。失败返回 None(由调用方判定低质量)。"""
    import trafilatura

    markdown = trafilatura.extract(
        html, output_format="markdown", include_links=True, include_tables=True,
        favor_precision=True,
    )
    title: Optional[str] = None
    author: Optional[str] = None
    published_time: Optional[str] = None
    try:
        meta = trafilatura.extract_metadata(html)
        if meta:
            title = meta.title or None
            author = meta.author or None
            published_time = meta.date or None
    except Exception:  # noqa: BLE001
        logger.debug("trafilatura metadata failed", exc_info=True)

    if not markdown:
        # 降级: readability-lxml
        try:
            from readability import Document

            doc = Document(html)
            title = title or doc.short_title()
            markdown = _strip_tags(doc.summary())
        except Exception:  # noqa: BLE001
            logger.warning("readability fallback failed", exc_info=True)

    if not markdown or len(markdown.strip()) < 80:
        return None  # 内容过短/无效页, 由 Extractor 判 low_quality

    return {
        "markdown": markdown.strip(),
        "title": title,
        "author": author,
        "lang": detect_lang(markdown),
        "published_time": published_time,
    }
