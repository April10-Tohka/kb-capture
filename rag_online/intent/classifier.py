"""意图识别分类器(见 docs/rag_online_pipeline.md §3.3)。

Gemini Flash + structured output(QueryAnalysis), 低延迟。
懒导入 langchain_google_genai; prompt 构造在 prompt.py(纯逻辑, 可单测)。
"""
from __future__ import annotations

import logging

from .prompt import SYSTEM_PROMPT, build_intent_prompt
from .schema import QueryAnalysis

logger = logging.getLogger(__name__)


class IntentClassifier:
    def __init__(self, api_key: str, model: str = "gemini-2.5-flash"):
        if not api_key:
            raise ValueError("GEMINI_API_KEY 未配置")
        self._api_key = api_key
        self._model = model
        self._structured = None

    def _ensure(self):
        """懒初始化 Gemini Flash + structured output。"""
        if self._structured is None:
            from langchain_core.messages import HumanMessage, SystemMessage
            from langchain_google_genai import ChatGoogleGenerativeAI

            llm = ChatGoogleGenerativeAI(model=self._model, google_api_key=self._api_key, temperature=0)
            self._structured = llm.with_structured_output(QueryAnalysis)
            self._HumanMessage = HumanMessage
            self._SystemMessage = SystemMessage
            logger.info("intent classifier ready", extra={"model": self._model})
        return self._structured

    def classify(self, question: str) -> QueryAnalysis:
        """对单条问题做意图识别, 返回 QueryAnalysis。

        单轮: 无会话历史输入, 仅 question。
        """
        structured = self._ensure()
        messages = [
            self._SystemMessage(content=SYSTEM_PROMPT),
            self._HumanMessage(content=build_intent_prompt(question)),
        ]
        result = structured.invoke(messages)
        logger.info("intent classified", extra={
            "intent": result.intent, "rewritten_query": result.rewritten_query,
        })
        return result
