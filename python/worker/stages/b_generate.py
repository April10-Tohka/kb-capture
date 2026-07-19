"""Stage B — 调 Gemini 把正文变成结构化笔记。

与 demo 的差异（Phase 5 设计升级）：
- demo 只产一个带 YAML frontmatter 的 markdown 字符串；
- 这里要求 Gemini 输出**结构化 JSON**（title/tags/ai_summary/my_thoughts/qa/markdown），
  再拆列落库（notes 表的独立列），qa_jsonb 供 Phase 7 RAG 切片检索。
- 用 response_mime_type="application/json" 强制 JSON 模式，并做 code-fence 兜底清洗。
"""
import json
from datetime import datetime

from google import genai
from google.genai import types

from common.config import GEMINI_API_KEY, GEMINI_MODEL, GEMINI_TIMEOUT
from worker.stages.a_fetch import MIN_RICH_LEN

_client = (
    genai.Client(api_key=GEMINI_API_KEY, http_options=types.HttpOptions(timeout=GEMINI_TIMEOUT))
    if GEMINI_API_KEY
    else None
)

_PROMPT_TEMPLATE = """你是一个专业的知识库管理助手。请阅读以下文章正文，并提取出相关信息。
你必须严格按照下面的 JSON 格式输出（不要添加任何多余的解释文字或 markdown 代码块）：

{{
  "title": "文章标题",
  "tags": ["核心标签1", "核心标签2", "核心标签3"],
  "ai_summary": "用一段话概括文章的核心内容和价值（300字左右，结构化要点）",
  "my_thoughts": "作为知识库主人，对这篇文章的思考、可延伸的方向、或与实践的结合点（中文）",
  "qa": [
    {{"q": "关于这篇文章的一个自测问题", "a": "对应的答案"}},
    {{"q": "另一个自测问题", "a": "对应的答案"}}
  ],
  "markdown": "完整笔记 Markdown：以 # 标题 开头，含 ## AI 摘要、## 我的想法（留空待主人填写）、## 原文链接 三个小节"
}}

正文如下（已截断至 15000 字）：
{content}
"""


def _sanitize_json(text: str) -> str:
    """去掉 Gemini 可能包裹的 ```json ... ``` 代码块，拿到纯 JSON 字符串。"""
    t = text.strip()
    if t.startswith("```"):
        # 去掉开头的 ``` 或 ```json
        t = t.strip("`")
        if t.lower().startswith("json"):
            t = t[4:]
        t = t.strip()
    return t


def build_lightweight_note(url: str, title: str, content: str) -> dict:
    """薄页面（正文 < MIN_RICH_LEN）的轻量笔记：不调 Gemini。

    只保留标题、原文片段与链接，ai_summary/qa 留空，等主人后续手工丰富。
    """
    md = f"# {title}\n\n> 原文链接：{url}\n\n{content}\n"
    return {
        "title": title,
        "tags": [],
        "ai_summary": "",
        "my_thoughts": "",
        "qa": [],
        "markdown": md,
    }


def generate(url: str, source: str, title: str, content: str) -> dict:
    """调用 Gemini 生成结构化笔记。返回 dict：
    {title, tags[], ai_summary, my_thoughts, qa[], markdown}。
    """
    if _client is None:
        raise RuntimeError("GEMINI_API_KEY 未配置，无法调用 Gemini。")
    if not content:
        raise ValueError("文章内容为空，无法生成笔记。")

    prompt = _PROMPT_TEMPLATE.format(content=content[:15000])

    resp = _client.models.generate_content(
        model=GEMINI_MODEL,
        contents=prompt,
        config=types.GenerateContentConfig(response_mime_type="application/json"),
    )

    data = json.loads(_sanitize_json(resp.text))

    # 兜底字段，避免缺列
    data.setdefault("title", title)
    data.setdefault("tags", [])
    data.setdefault("ai_summary", "")
    data.setdefault("my_thoughts", "")
    data.setdefault("qa", [])
    data.setdefault("markdown", "")
    return data
