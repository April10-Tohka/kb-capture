"""意图识别 structured output schema(见 docs/rag_online_pipeline.md §3.2)。

pydantic 模型, 供 Gemini with_structured_output 使用。
intent 四类: retrieval_qa(检索) / chitchat(闲聊) / clarification_needed(反问) / out_of_scope(超范围)。
单轮: 无会话历史, rewritten_query 仅轻量规范化。
"""
from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field


IntentType = Literal["retrieval_qa", "chitchat", "clarification_needed", "out_of_scope"]


class QueryAnalysis(BaseModel):
    """Gemini structured output 的目标 schema。"""

    intent: IntentType = Field(
        description="问题意图分类: retrieval_qa=需检索知识库的技术问题; "
        "chitchat=打招呼/闲聊; clarification_needed=问题过于模糊需反问; "
        "out_of_scope=与技术博客知识库明显无关"
    )
    rewritten_query: str = Field(
        description="规范化后的完整问题; 单轮场景下通常≈原问题, 仅清理残留占位符/合并空白/"
        "必要时补全为完整问句; 不做跨轮指代消解"
    )
    filters: Optional[dict] = Field(
        default=None,
        description="从问题抽取的检索过滤条件, 如 {'lang': 'zh', 'published_after': '2024-01-01'}; "
        "仅限 payload 已知字段(lang/published_time/url 域名), 无则 null",
    )
    clarification_prompt: Optional[str] = Field(
        default=None,
        description="仅当 intent=clarification_needed 时填写, 向用户提出的反问; 其余 intent 留 null",
    )
