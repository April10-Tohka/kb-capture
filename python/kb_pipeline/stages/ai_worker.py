"""AI Processing Worker stage(骨架占位)。

消费 {env}.kb-lib.article.extracted.v1, 调用 LLM 结构化输出
(summary/category/tags/core_points/note_content),
透传元数据与清洗后全文, 投递 {env}.kb-lib.article.processed.v1(自包含资产写入命令)。
运行: python -m kb_pipeline.stages.ai_worker
"""


def main() -> None:
    # TODO(代码阶段): 实现 LLM 结构化输出 + processed 投递
    print("kb_pipeline.stages.ai_worker skeleton: 待实现")


if __name__ == "__main__":
    main()
