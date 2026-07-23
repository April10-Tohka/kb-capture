"""答案生成：优先 LangChain（ChatGoogleGenerativeAI），缺失时回退 google.genai。

两级保障：若 langchain_google_genai 未安装或其调用在运行时失败，自动改用
rag/retrieve 原先验证过的 google.genai 直连路径，避免引入 LangChain 后反而
让生成环节变脆。
"""
from common.config import GEMINI_API_KEY, GEMINI_MODEL


def generate(system_prompt: str, user_prompt: str) -> str:
    try:
        from langchain_core.messages import HumanMessage, SystemMessage
        from langchain_google_genai import ChatGoogleGenerativeAI

        llm = ChatGoogleGenerativeAI(model=GEMINI_MODEL, temperature=0.3)
        resp = llm.invoke(
            [SystemMessage(content=system_prompt), HumanMessage(content=user_prompt)]
        )
        return (resp.content or "").strip()
    except Exception as e:
        print(f"⚠️ LangChain 生成失败，回退 google.genai: {e}")
        return _generate_fallback(system_prompt, user_prompt)


def _generate_fallback(system_prompt: str, user_prompt: str) -> str:
    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY 未配置，无法合成答案。")
    from google import genai

    client = genai.Client(api_key=GEMINI_API_KEY)
    resp = client.models.generate_content(
        model=GEMINI_MODEL, contents=[system_prompt, user_prompt]
    )
    return (resp.text or "").strip()
