"""rag_online.intent — 意图识别 + Query 规范化(见 docs/rag_online_pipeline.md §3)。

单轮设定: 输入只有当前 question, 不做跨轮指代消解;
rewritten_query 退化为轻量规范化(去占位符/合并空白/补全问句)。
意图识别用 Gemini Flash(低延迟), 一次 structured output 调用合并"分类+规范化+过滤抽取"。
"""
