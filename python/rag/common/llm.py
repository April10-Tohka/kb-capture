"""Gemini 对话模型封装（LangChain ChatGoogleGenerativeAI）。

离线阶段用它把网页正文转成结构化笔记（强制 JSON 输出）。在线阶段不依赖它。
"""
from common.config import GEMINI_API_KEY, GEMINI_MODEL, GEMINI_TIMEOUT


def build_llm(temperature: float = 0.3):
    """构造一个 ChatGoogleGenerativeAI 实例。

    - convert_system_message_to_human：Gemini 不原生支持 system role，转成 human。
    - response_mime_type=application/json：开启 JSON 模式，便于直接 json.loads。
    """
    from langchain_google_genai import ChatGoogleGenerativeAI

    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY 未配置，无法调用 Gemini。")
    return ChatGoogleGenerativeAI(
        model=GEMINI_MODEL,
        google_api_key=GEMINI_API_KEY,
        temperature=temperature,
        timeout=GEMINI_TIMEOUT,
        convert_system_message_to_human=True,
        model_kwargs={"response_mime_type": "application/json"},
    )
