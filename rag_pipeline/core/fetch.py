"""抓取(见 docs §5.1): httpx 为主, 检测到 SPA 特征降级 Playwright。

重试策略: 仅对 超时 / 5xx / 429 做指数退避重试(max_retries 次); 404/403 直接判失败。
httpx / playwright 懒导入。
"""
from __future__ import annotations

import logging
import re
import time
from typing import Optional

logger = logging.getLogger(__name__)

_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)
_SPA_RE = re.compile(r'<div[^>]+id="(root|app)"[^>]*>\s*</div>', re.IGNORECASE)


class FetchError(Exception):
    """抓取失败(4xx 非重试 / 重试耗尽)。"""


def _is_spa(html: str) -> bool:
    """检测 SPA 特征: root/app 容器近乎空且整体 HTML 过短。"""
    if len(html) < 4000 and _SPA_RE.search(html):
        return True
    return False


def _fetch_playwright(url: str, timeout: float) -> str:
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(user_agent=_USER_AGENT)
        page.goto(url, timeout=timeout * 1000, wait_until="networkidle")
        html = page.content()
        browser.close()
    return html


def fetch(url: str, timeout: float = 30.0, max_retries: int = 3) -> tuple[str, int, Optional[str], str, str]:
    """抓取 url, 返回 (html, http_status, content_type, final_url, fetch_method)。

    final_url: httpx 跟随重定向后的最终 URL(playwright 兜底时为原 url)。
    fetch_method: "http" 或 "playwright"(SPA 兜底)。
    失败抛 FetchError。
    """
    import httpx

    last_err: Optional[Exception] = None
    for attempt in range(max_retries):
        try:
            r = httpx.get(
                url, timeout=timeout, follow_redirects=True,
                headers={"User-Agent": _USER_AGENT},
            )
            if r.status_code in (403, 404):
                raise FetchError(f"http {r.status_code}")
            if r.status_code >= 500 or r.status_code == 429:
                raise FetchError(f"http {r.status_code}")  # 可重试
            html = r.text
            final_url = str(r.url)
            fetch_method = "http"
            if _is_spa(html):
                logger.info("spa detected, fallback to playwright", extra={"url": url})
                try:
                    html = _fetch_playwright(url, timeout)
                    fetch_method = "playwright"
                except Exception as e:  # noqa: BLE001
                    logger.warning("playwright fallback failed, keep httpx html", extra={"url": url, "err": str(e)})
            return html, r.status_code, r.headers.get("content-type"), final_url, fetch_method
        except FetchError as e:
            last_err = e
            if str(e) in ("http 403", "http 404"):
                raise  # 不重试
            time.sleep(2 ** attempt)
        except httpx.HTTPError as e:
            last_err = e
            time.sleep(2 ** attempt)
    raise FetchError(f"max retries ({max_retries}) exceeded: {last_err}")
