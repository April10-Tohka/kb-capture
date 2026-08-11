"""source_type 受控值(见 docs/temp.md §13): URL 域名启发式判断。

受控词表: x / wechat / blog / github / documentation / paper / newsletter / other
纯逻辑, 仅依赖标准库, 便于单测。
"""
from __future__ import annotations

from urllib.parse import urlparse

SOURCE_TYPES = ("x", "wechat", "blog", "github", "documentation", "paper", "newsletter", "other")


def detect_source_type(url: str) -> str:
    """域名启发式: x.com/twitter→x, mp.weixin→wechat, github.com→github,
    arxiv→paper, *.substack→newsletter, docs.*/developer.*/readthedocs→documentation,
    其余默认 blog。
    """
    host = (urlparse(url).hostname or "").lower()
    if "x.com" in host or "twitter.com" in host:
        return "x"
    if "weixin.qq.com" in host or "mp.weixin" in host:
        return "wechat"
    if "github.com" in host or "raw.githubusercontent.com" in host:
        return "github"
    if "arxiv.org" in host:
        return "paper"
    if "substack.com" in host:
        return "newsletter"
    if host.startswith("docs.") or host.startswith("developer.") or "readthedocs.io" in host:
        return "documentation"
    return "blog"
