"""答案生成器(见 docs/rag_online_pipeline.md §7)。

Gemini Pro 非流式生成。懒导入 langchain_google_genai。
兜底分支(无 context)直接生成, 不带引用。
"""
from __future__ import annotations

import logging

from .prompt import SYSTEM_PROMPT, build_user_prompt

logger = logging.getLogger(__name__)


class Generator:
    def __init__(self, api_key: str, model: str = "gemini-2.5-pro"):
        if not api_key:
            raise ValueError("GEMINI_API_KEY 未配置")
        self._api_key = api_key
        self._model = model
        self._llm = None

    def _ensure(self):
        if self._llm is None:
            from langchain_core.messages import HumanMessage, SystemMessage
            from langchain_google_genai import ChatGoogleGenerativeAI

            self._llm = ChatGoogleGenerativeAI(
                model=self._model, google_api_key=self._api_key, temperature=0.3
            )
            self._HumanMessage = HumanMessage
            self._SystemMessage = SystemMessage
            logger.info("generator ready", extra={"model": self._model})
        return self._llm

    def generate(self, question: str, context: str) -> str:
        """基于 context 生成答案(含 [n] 引用)。非流式, 返回完整文本。

        context 为空时不应调用本函数(由调用方走兜底); 调用方负责 map_citations。
        """
        llm = self._ensure()
        messages = [
            self._SystemMessage(content=SYSTEM_PROMPT),
            self._HumanMessage(content=build_user_prompt(question, context)),
        ]
        resp = llm.invoke(messages)
        return resp.content

    def generate_without_context(self, question: str, system_override: str | None = None) -> str:
        """兜底生成(无检索资料): chitchat / out_of_scope / clarification。

        用默认 system_prompt 或自定义 system_override(clarification 场景)。
        """
        llm = self._ensure()
        sys_msg = system_override if system_override else (
            "你是用户个人技术知识库的问答助手。用户的问题不需要检索知识库, 请直接友好地回复。"
        )
        messages = [
            self._SystemMessage(content=sys_msg),
            self._HumanMessage(content=question),
        ]
        resp = llm.invoke(messages)
        return resp.content
