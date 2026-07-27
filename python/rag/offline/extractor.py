"""节点 1 — ETL / 抓取网页并抽取纯净正文（LangChain 不涉及此处，沿用 httpx+bs4+readability）。

保留原 a_fetch 的两处关键经验：
1. 微信公众号优先直取 #js_content（通用 readability 对微信常抓错容器）。
2. 抓取结果疑似被拦截/精简页时，按 UI 噪声词占比判定，触发重试。

这是 RAG 离线阶段的入口：从 Kafka 拿到的 URL 在这里被重新抓取（不是消费 PG notes）。
"""
import asyncio

import httpx
from bs4 import BeautifulSoup
from readability import Document

from common.config import HTTP_TIMEOUT

# 微信公众号文章正文容器 id；命中则直取，比通用 readability 更稳
_WEIXIN_CONTENT_ID = "js_content"
# 疑似被拦截/精简页时大量出现的 UI 噪声词，用于校验抽取是否成功
_UI_NOISE = [
    "在看", "赞", "分享", "留言", "收藏", "听过", "小程序", "视频",
    "微信扫一扫", "识别二维码", "环境异常", "请使用微信客户端",
]

# 正文长度阈值（字符数）：
# - < MIN_CONTENT_LEN：视为空页 / 被拦截（JS 墙、反爬壳），任务置 failed。
# - MIN_CONTENT_LEN <= len < MIN_RICH_LEN：薄页面（索引页/落地页），
#   不调 Gemini，直接存轻量笔记，避免拿几句话去生成垃圾 AI 摘要。
# - >= MIN_RICH_LEN：正常长文，走完整 Gemini 结构化笔记。
MIN_CONTENT_LEN = 20
MIN_RICH_LEN = 80


def _extract_content(html: str, url: str) -> tuple:
    """从 HTML 中抽取 (title, content)。微信直取 #js_content，其余回落 readability。"""
    soup = BeautifulSoup(html, "html.parser")

    # 标题：<title> 优先；微信等站点 <title> 常为空，回落 og:title
    title = ""
    title_tag = soup.find("title")
    if title_tag:
        title = title_tag.get_text(strip=True)
    if not title:
        og = soup.find("meta", attrs={"property": "og:title"}) or \
             soup.find("meta", attrs={"name": "og:title"})
        if og and og.get("content"):
            title = og["content"].strip()

    content = ""
    if "mp.weixin.qq.com" in url:
        jc = soup.find(id=_WEIXIN_CONTENT_ID)
        if jc:
            content = jc.get_text(separator="\n", strip=True)

    # 通用回落：微信未命中容器 / 非微信站点
    if len(content) < 200:
        doc = Document(html)
        if not title:
            title = doc.title()
        content = BeautifulSoup(doc.summary(), "html.parser").get_text(
            separator="\n", strip=True
        )

    return title, content


def _looks_like_junk(content: str) -> bool:
    """判定抓取结果是否无效（真·被拦截/空页）。

    仅当「短到无意义」(< MIN_CONTENT_LEN) 或「被 UI 噪声词主导」时返回 True。
    薄但真实的正文（MIN_CONTENT_LEN 起）不在此列，交由调用方按 MIN_RICH_LEN 分流。
    """
    if len(content) < MIN_CONTENT_LEN:
        return True
    noise_chars = sum(content.count(w) * len(w) for w in _UI_NOISE)
    return noise_chars >= 30 and noise_chars * 2 >= len(content)


async def fetch(url: str) -> dict:
    """获取网页 HTML 并提取纯净正文与标题（带重试与拦截检测）。"""
    referer = "https://mp.weixin.qq.com/" if "mp.weixin.qq.com" in url else url
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Referer": referer,
    }

    for attempt in range(2):  # 第 1 次失败则重试 1 次
        try:
            async with httpx.AsyncClient(timeout=HTTP_TIMEOUT, follow_redirects=True) as http_client:
                response = await http_client.get(url, headers=headers)
                response.raise_for_status()
                html_content = response.text

            title, content = _extract_content(html_content, url)

            if _looks_like_junk(content):
                if attempt == 0:
                    print("⚠️ 抓取到的正文疑似被拦截（内容为空或仅含 UI 元素），3 秒后重试...")
                    await asyncio.sleep(3)
                    continue
                print("⚠️ 重试后仍未能提取到有效正文，跳过此链接。")
                return {"title": title, "content": ""}

            return {"title": title, "content": content}

        except Exception as e:
            if attempt == 0:
                print(f"⚠️ 抓取异常（{e}），3 秒后重试...")
                await asyncio.sleep(3)
                continue
            print(f"❌ 抓取网页失败: {e}")
            return {"title": "", "content": ""}

    return {"title": "", "content": ""}
