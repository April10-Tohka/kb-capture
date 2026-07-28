"""答案生成 prompt 模板(见 docs/rag_online_pipeline.md §7)。

纯字符串构造, 不依赖 langchain, 便于单测。
system_prompt 约束: 只依据资料回答 / [n] 标注引用 / 不足时告知未找到不编造。
"""
from __future__ import annotations


SYSTEM_PROMPT = """你是用户个人技术知识库的问答助手。

回答规则:
1. 只依据下方提供的资料回答问题, 资料标注了编号 [1][2]...
2. 回答时在对应内容后用 [编号] 标注引用来源, 如 "...支持多种网络模式[1]"
3. 若资料不足以回答, 明确告知用户"知识库中未找到相关内容", 不要编造
4. 优先使用中文回答(除非用户用英文提问或资料为英文)
5. 保持简洁准确, 不要过度展开与问题无关的内容
"""


def build_user_prompt(question: str, context: str) -> str:
    """构造 user 消息: 问题 + 带编号的资料上下文。

    context 由 context_builder.build_context 生成(带 [n] 编号)。
    无资料(context 为空)时走兜底, 不调用本函数。
    """
    return f"""参考资料:

{context}

用户问题: {question}
"""
