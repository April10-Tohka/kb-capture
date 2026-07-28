"""rag_online.generation — 答案生成(Gemini Pro 非流式) + 引用映射(见 docs/rag_online_pipeline.md §7)。

非流式: 飞书 edit 整条替换, 不适合高频流式增量; Python 同步生成完整答案。
引用: 答案中 [n] 编号映射回 chunk 的 {url, title}, 供 Go 侧渲染来源链接。
"""
