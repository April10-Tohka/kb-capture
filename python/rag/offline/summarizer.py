"""节点 2 — 调 Gemini（LangChain ChatGoogleGenerativeAI）把正文变成结构化笔记。

与原 b_generate 的差异：
- 用 rag.common.llm.build_llm()（ChatGoogleGenerativeAI）替代裸 google-genai；
- 强制 JSON 模式（response_mime_type=application/json），产出结构化 dict：
  {title, tags, ai_summary, my_thoughts, qa[], markdown}。
- 薄页面（正文 < MIN_RICH_LEN）跳过 LLM，直接存轻量笔记。
"""
import json

from rag.common.llm import build_llm
from rag.offline.extractor import MIN_RICH_LEN

# 系统角色：知识库管理助手
_SYSTEM = (
    "你是一个专业的知识库管理助手。你会阅读用户给的文章正文，"
    "提取核心信息并严格按指定 JSON 格式输出，不要添加任何多余解释文字或 markdown 代码块。"
)

# 用户提示模板（{} 里填正文）
_PROMPT_TEMPLATE = """请阅读以下文章正文，并提取出相关信息。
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
    """调用 Gemini（ChatGoogleGenerativeAI）生成结构化笔记。返回 dict：
    {title, tags[], ai_summary, my_thoughts, qa[], markdown}。
    """
    llm = build_llm()
    prompt = _PROMPT_TEMPLATE.format(content=content[:15000])

    from langchain_core.messages import HumanMessage, SystemMessage

    resp = llm.invoke([SystemMessage(content=_SYSTEM), HumanMessage(content=prompt)])
    data = json.loads(_sanitize_json(resp.content))

    # 兜底字段，避免缺列
    data.setdefault("title", title)
    data.setdefault("tags", [])
    data.setdefault("ai_summary", "")
    data.setdefault("my_thoughts", "")
    data.setdefault("qa", [])
    data.setdefault("markdown", "")
    return data
