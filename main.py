import json
import re
import os
import asyncio
import threading
import httpx
from datetime import datetime
from bs4 import BeautifulSoup
from readability import Document
from google import genai
import lark_oapi as lark
from lark_oapi.api.docx.v1 import (
    ConvertDocumentRequest,
    ConvertDocumentRequestBody,
    CreateDocumentBlockDescendantRequest,
    CreateDocumentBlockDescendantRequestBody,
)
from lark_oapi.api.wiki.v2 import CreateSpaceNodeRequest
from lark_oapi.api.wiki.v2.model.node import Node

# ==========================================
# 1. 核心配置区 (请在此处修改你的专属配置)
# ==========================================
LARK_APP_ID = "cli_aac1729fb2f89e18"
LARK_APP_SECRET = "ximhKMFzdomkqs5N3w70ceJpnRlIyknl"
GEMINI_API_KEY = "AQ.Ab8RN6KteJgfvVGD68FiBhIa5W5AZojiB3q5WX7SVEuiQFNNQQ"
GEMINI_MODEL = "gemini-2.5-flash"
# 你的 Obsidian 本地仓库路径 (务必使用绝对路径，例如 C:\Users\xxx\Documents\Obsidian\Inbox)
OBSIDIAN_INBOX_DIR = "C:\\Users\\Minato\\Desktop\\计算机知识库"

# ==========================================
# 飞书知识库（Wiki）配置 —— 笔记的主存储位置
# ==========================================
# 获取方式见文末说明。把下面两个值替换成你自己的即可。
# 如果留空或保持占位符，程序会跳过飞书写入、只保留本地备份。
LARK_WIKI_SPACE_ID = "7660028376635166236"
LARK_WIKI_PARENT_NODE_TOKEN = ""

# ==========================================
# 2. 初始化环境
# ==========================================
if not os.path.exists(OBSIDIAN_INBOX_DIR):
    os.makedirs(OBSIDIAN_INBOX_DIR)

client = genai.Client(api_key=GEMINI_API_KEY)

# 飞书 OpenAPI 客户端（用于调用 wiki / docx 接口，内部自动管理 tenant_access_token）
lark_client = lark.Client.builder().app_id(LARK_APP_ID).app_secret(LARK_APP_SECRET).build()


# ==========================================
# 3. 核心功能函数
# ==========================================
# 微信公众号文章正文容器 id；命中则直取，比通用 readability 更稳
_WEIXIN_CONTENT_ID = "js_content"
# 疑似被拦截/精简页时大量出现的 UI 噪声词，用于校验抽取是否成功
_UI_NOISE = ["在看", "赞", "分享", "留言", "收藏", "听过", "小程序", "视频",
             "微信扫一扫", "识别二维码", "环境异常", "请使用微信客户端"]


def _extract_content(html: str, url: str) -> tuple:
    """从 HTML 中抽取 (title, content)。

    微信公众号优先直取 #js_content（通用 readability 对微信常抓错容器）；
    其余站点回落 readability。
    """
    soup = BeautifulSoup(html, "html.parser")

    # 标题：<title> 优先；微信等站点 <title> 常为空，回落 og:title / readability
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
    """判定抓取结果是否无效：过短，或被拦截页的 UI 噪声词主导。"""
    if len(content) < 200:
        return True
    # 统计噪声词占用的字符数（按词长加权），避免被空格撑大的总长度干扰
    noise_chars = sum(content.count(w) * len(w) for w in _UI_NOISE)
    # 噪声字符占比 >= 一半 且 达到一定量时，视为拦截/精简页
    return noise_chars >= 30 and noise_chars * 2 >= len(content)


async def fetch_and_clean_article(url: str) -> dict:
    """获取网页 HTML 并提取纯净正文与标题（带重试与拦截检测）。"""
    # 微信需带 Referer，否则易返回验证/精简页；其余站点用自身域名作 Referer
    referer = "https://mp.weixin.qq.com/" if "mp.weixin.qq.com" in url else url
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Referer": referer,
    }

    for attempt in range(2):  # 第 1 次失败则重试 1 次
        try:
            async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as http_client:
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


def generate_obsidian_note(url: str, source: str, title: str, content: str) -> str:
    """调用 Gemini 生成 Markdown"""
    if not content:
        raise ValueError("文章内容为空。")

    # 获取当前日期
    today_str = datetime.now().strftime("%Y-%m-%d")

    prompt = f"""
    你是一个专业的知识库管理助手。请阅读以下文章正文，并提取出相关信息。
    你必须严格按照以下的 Markdown 格式输出，不要添加任何多余的解释文字，确保可以直接写入 .md 文件：

    ---
    title: {title}
    source: "[[{source}]]"
    url: "{url}"
    date: {today_str}
    tags: [根据内容提取3-5个核心标签]
    ai_summary: [用一段话概括文章的核心内容和价值]
    ---

    # {title}

    ## AI 摘要
    [在这里输出详细的结构化摘要，包括核心观点和结论，字数在300字左右]

    ## 我的想法


    ## 原文链接
    [{source}]({url})

    以下是文章正文：
    {content[:15000]}
    """

    response = client.models.generate_content(
        model=GEMINI_MODEL,
        contents=prompt,
    )
    return response.text


def save_to_obsidian(markdown_content: str, title: str):
    """将生成的 Markdown 内容写入本地 Obsidian 文件夹"""
    # 替换掉 Windows/Mac 文件系统中不允许的特殊字符
    safe_title = re.sub(r'[\\/*?:"<>|\n\r]', "", title).strip()
    if not safe_title or safe_title == "[no-title]":
        safe_title = f"未命名推文_{datetime.now().strftime('%Y%m%d%H%M%S')}"

    file_path = os.path.join(OBSIDIAN_INBOX_DIR, f"{safe_title}.md")

    with open(file_path, "w", encoding="utf-8") as f:
        f.write(markdown_content)
    print(f"✅ 成功! 笔记已写入: {file_path}\n")


# ==========================================
# 3.5 飞书知识库写入（主存储）
# ==========================================
def _strip_frontmatter(md: str) -> str:
    """去掉 Obsidian 的 YAML frontmatter（飞书文档没有对应物）"""
    if md.startswith("---"):
        parts = md.split("---", 2)
        if len(parts) >= 3:
            return parts[2].lstrip("\n")
    return md


def _convert_markdown_to_blocks(markdown: str) -> tuple:
    """调用官方 convert 接口，把 Markdown 转成飞书 docx 块。

    相比手写解析，服务端转换能正确处理加粗/斜体/链接/表格等富文本。
    返回 (blocks, first_level_block_ids)：
      - blocks: 全部块（含顶层与嵌套子块），作为 descendant 接口的 descendants
      - first_level_block_ids: 顶层块 id 列表，作为 descendant 接口的 children_id
    """
    req = (
        ConvertDocumentRequest.builder()
        .request_body(
            ConvertDocumentRequestBody.builder()
            .content_type("markdown")
            .content(markdown)
            .build()
        )
        .build()
    )
    resp = lark_client.docx.v1.document.convert(req)
    if not resp.success():
        raise RuntimeError(f"Markdown 转换失败: code={resp.code}, msg={resp.msg}")

    blocks = resp.data.blocks or []
    first_level_ids = resp.data.first_level_block_ids or []

    # ⚠️ 官方要求：插入前必须去掉表格块的只读字段 merge_info，否则会报错
    for b in blocks:
        table = getattr(b, "table", None)
        prop = getattr(table, "property", None) if table else None
        if prop is not None and getattr(prop, "merge_info", None) is not None:
            prop.merge_info = None

    return blocks, first_level_ids


def _create_wiki_doc(title: str) -> tuple:
    """在飞书知识库创建一篇 docx 文档，返回 (document_id, url)"""
    node_builder = (
        Node.builder()
        .obj_type("docx")  # 文档类型（必填）：docx / sheet / mindnote / bitable ...
        .node_type("origin")  # 节点类型（必填）：origin=实体节点；shortcut=快捷方式
        .title(title)
    )
    # 父节点为空则挂到知识库根目录；填了才设置，避免传空串触发字段校验
    if LARK_WIKI_PARENT_NODE_TOKEN:
        node_builder = node_builder.parent_node_token(LARK_WIKI_PARENT_NODE_TOKEN)

    req = (
        CreateSpaceNodeRequest.builder()
        .space_id(LARK_WIKI_SPACE_ID)
        .request_body(node_builder.build())
        .build()
    )
    resp = lark_client.wiki.v2.space_node.create(req)
    if not resp.success():
        raise RuntimeError(f"创建知识库节点失败: code={resp.code}, msg={resp.msg}")
    data = resp.data
    node = getattr(data, "node", None) or data
    # ⚠️ 关键：写块接口要的是底层 docx 文档的 document_id，即 obj_token（形如 doxxx...）；
    #   node_token 是知识库节点 token（形如 N/Txxx...），命名空间不同，不能用来写块。
    doc_id = getattr(node, "obj_token", None) or getattr(node, "node_token", None)
    url = getattr(node, "url", "")
    print(f"📄 已创建节点：node_token={getattr(node, 'node_token', None)} | "
          f"document_id(obj_token)={doc_id} | url={url}")
    if not doc_id:
        raise RuntimeError("未能获取文档 document_id（obj_token）")
    return doc_id, url


def _insert_descendants(document_id: str, blocks: list, first_level_ids: list):
    """用「创建嵌套块」接口把 convert 产出的块树写入文档根节点。

    document_id 与 block_id 均为文档根（= obj_token）；children_id 为顶层块 id，
    descendants 为对应子树的全部块。单次最多 1000 个块，按顶层块贪心分批。
    """
    if not first_level_ids:
        print("⚠️ 转换结果为空，跳过写入。")
        return

    id2block = {b.block_id: b for b in blocks}

    def subtree(root_id: str) -> list:
        """收集某个顶层块及其所有后代块对象（先序）"""
        out, stack = [], [root_id]
        while stack:
            cur = stack.pop()
            b = id2block.get(cur)
            if b is None:
                continue
            out.append(b)
            for ch in reversed(b.children or []):
                stack.append(ch)
        return out

    MAX_PER_CALL = 1000
    index = 0
    batch_ids, batch_desc = [], []

    def flush():
        nonlocal index, batch_ids, batch_desc
        if not batch_ids:
            return
        req = (
            CreateDocumentBlockDescendantRequest.builder()
            .document_id(document_id)
            .block_id(document_id)  # 文档根：block_id == document_id
            .document_revision_id(-1)
            .request_body(
                CreateDocumentBlockDescendantRequestBody.builder()
                .children_id(batch_ids)
                .index(index)
                .descendants(batch_desc)
                .build()
            )
            .build()
        )
        resp = lark_client.docx.v1.document_block_descendant.create(req)
        if not resp.success():
            raise RuntimeError(f"写入文档块失败: code={resp.code}, msg={resp.msg}")
        index += len(batch_ids)
        batch_ids, batch_desc = [], []

    for tid in first_level_ids:
        st = subtree(tid)
        if batch_ids and len(batch_desc) + len(st) > MAX_PER_CALL:
            flush()
        batch_ids.append(tid)
        batch_desc.extend(st)
    flush()


def save_to_lark_wiki(markdown_content: str, title: str):
    """把生成的 Markdown 笔记写入飞书知识库（主存储）。

    官方三步流程：建节点(docx) → convert 转块 → 创建嵌套块写入。
    """
    if not LARK_WIKI_SPACE_ID or LARK_WIKI_SPACE_ID.startswith("在此填写"):
        print("⚠️ 未配置 LARK_WIKI_SPACE_ID，跳过飞书知识库写入（仅本地备份）。")
        return

    safe_title = (title or "").strip() or f"未命名笔记_{datetime.now().strftime('%Y%m%d%H%M%S')}"
    # 1) 建节点（同时创建 docx 文档），拿到 document_id(obj_token)
    doc_id, url = _create_wiki_doc(safe_title)
    # 2) 官方 convert 接口把 Markdown 转成块（剥离 frontmatter，服务端处理富文本）
    blocks, first_level_ids = _convert_markdown_to_blocks(_strip_frontmatter(markdown_content))
    # 3) 把块树写入文档根
    _insert_descendants(doc_id, blocks, first_level_ids)
    print(f"✅ 飞书知识库文档已创建: {url or doc_id}\n")


# ==========================================
# 4. 任务调度逻辑
# ==========================================
async def async_process_article_task(url: str, source: str):
    """组合完整的处理流水线（抓取 -> AI处理 -> 写入文件）"""
    print(f"\n🚀 开始处理来自 [{source}] 的链接: {url}")

    article_data = await fetch_and_clean_article(url)
    if not article_data["content"]:
        print("⚠️ 无法提取到有效正文，跳过此链接。")
        return

    try:
        print("🧠 正在请求 Gemini 大模型提取摘要...")
        markdown_note = generate_obsidian_note(
            url=url,
            source=source,
            title=article_data["title"],
            content=article_data["content"]
        )
        # 主存储：飞书知识库
        try:
            save_to_lark_wiki(markdown_note, article_data["title"])
        except Exception as e:
            print(f"❌ 飞书知识库写入失败: {e}")

        # 本地备份：Obsidian 文件夹
        try:
            save_to_obsidian(markdown_note, article_data["title"])
        except Exception as e:
            print(f"⚠️ 本地备份写入失败: {e}")

    except Exception as e:
        print(f"❌ 大模型处理失败: {e}")


# ==========================================
# 5. 飞书长连接回调处理
# ==========================================
def do_p2_im_message_receive_v1(data: lark.im.v1.P2ImMessageReceiveV1) -> None:
    """当飞书群收到新消息时，会触发此回调"""
    try:
        # 从嵌套的数据结构中提取 content (JSON字符串)
        content_str = data.event.message.content
        content_dict = json.loads(content_str)
        text = content_dict.get("text", "")

        # 使用正则表达式寻找消息中包含的 URL
        urls = re.findall(r'(https?://[^\s]+)', text)
        if not urls:
            return  # 如果聊天内容里没有链接，直接忽略

        target_url = urls[0]

        # 粗略判断来源
        source = "未知来源"
        if "mp.weixin.qq.com" in target_url:
            source = "微信推文"
        elif "twitter.com" in target_url or "x.com" in target_url:
            source = "X (Twitter)"
        else:
            source = "网页文章"

        # 【关键】因为此回调函数是同步的，为了不卡死飞书的 WebSocket，我们需要开一个子线程来运行耗时的异步任务
        def run_in_thread():
            asyncio.run(async_process_article_task(target_url, source))

        threading.Thread(target=run_in_thread).start()

    except Exception as e:
        print(f"❌ 解析飞书消息出错: {e}")


# ==========================================
# 6. 主程序启动入口
# ==========================================
if __name__ == "__main__":
    # 注册事件
    event_handler = lark.EventDispatcherHandler.builder("", "") \
        .register_p2_im_message_receive_v1(do_p2_im_message_receive_v1) \
        .build()

    # 创建长连接客户端
    cli = lark.ws.Client(
        LARK_APP_ID,
        LARK_APP_SECRET,
        event_handler=event_handler,
        log_level=lark.LogLevel.INFO,  # 改为 INFO，避免 DEBUG 日志刷屏
        domain=lark.LARK_DOMAIN
    )

    print(f"==================================================")
    print(f"🤖 Obsidian AI 助手已启动！监听中...")
    print(f"📂 本地备份目录: {os.path.abspath(OBSIDIAN_INBOX_DIR)}")
    if LARK_WIKI_SPACE_ID and not LARK_WIKI_SPACE_ID.startswith("在此填写"):
        print(f"📚 飞书知识库 space_id: {LARK_WIKI_SPACE_ID}")
    else:
        print(f"📚 飞书知识库: 未配置（仅本地备份）")
    print(f"==================================================")

    # 启动客户端（此方法会一直保持运行并阻塞主线程）
    cli.start()
