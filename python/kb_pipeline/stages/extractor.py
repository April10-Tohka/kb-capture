"""Content Extractor stage(骨架占位)。

消费 {env}.kb-lib.article.fetched.v1, 从 snapshot_path 读取原始 HTML,
提取正文 + Markdown 化 + 元数据(title/author/published_at):
- 有效: 投递 {env}.kb-lib.article.extracted.v1
- 正文为空/非文章: 投递 {env}.kb-lib.article.rejected.v1
运行: python -m kb_pipeline.stages.extractor
"""


def main() -> None:
    # TODO(代码阶段): 实现正文提取 + extracted/rejected 判定
    print("kb_pipeline.stages.extractor skeleton: 待实现")


if __name__ == "__main__":
    main()
