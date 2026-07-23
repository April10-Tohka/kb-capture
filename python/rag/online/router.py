"""意图 Router：把用户问题分类为 A / B / C，并映射出对应的人设与候选窗口。

实现：用 ChatGoogleGenerativeAI + with_structured_output 做轻量分类（LangChain）。
失败时（API 不可用 / 解析失败）回退到默认意图 B，保证链路不中断。
注：分类会多一次小模型调用；若在意延迟，可后续替换为关键词启发式（保持同一接口）。
"""
from dataclasses import dataclass

from common.config import GEMINI_API_KEY, GEMINI_MODEL
from rag.online.prompts import PERSONA_A, PERSONA_B, PERSONA_C, ROUTER_PROMPT

# 各意图的候选窗口（重排前的融合候选数）：深潜给大池深挖，综述给小池。
WINDOW_A = 30
WINDOW_B = 20
WINDOW_C = 15


@dataclass
class Intent:
    name: str          # "A" | "B" | "C"
    persona: str       # system 人设文本
    window: int        # 候选窗口


INTENT_MAP = {
    "A": Intent("A", PERSONA_A, WINDOW_A),
    "B": Intent("B", PERSONA_B, WINDOW_B),
    "C": Intent("C", PERSONA_C, WINDOW_C),
}
DEFAULT_INTENT = INTENT_MAP["B"]


class IntentRouter:
    def classify(self, query: str) -> Intent:
        if not GEMINI_API_KEY:
            return DEFAULT_INTENT
        try:
            from typing import Literal

            from langchain_google_genai import ChatGoogleGenerativeAI
            from pydantic import BaseModel, Field

            class _Schema(BaseModel):
                intent: Literal["A", "B", "C"] = Field(description="问题意图分类")
                reason: str = Field(description="一句话分类理由")

            llm = ChatGoogleGenerativeAI(model=GEMINI_MODEL, temperature=0)
            structured = llm.with_structured_output(_Schema)
            res = structured.invoke(prompts.ROUTER_PROMPT.format(query=query))
            return INTENT_MAP.get(res.intent, DEFAULT_INTENT)
        except Exception as e:
            print(f"⚠️ 意图分类失败，回退默认意图 B: {e}")
            return DEFAULT_INTENT
