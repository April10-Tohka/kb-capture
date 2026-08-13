"""Asset Writer stage(骨架占位)。

消费 {env}.kb-lib.article.processed.v1, 落盘 Article Asset
(article.md / metadata.json / snapshot)并写入 article_assets 等表,
投递 {env}.kb-lib.article.created.v1。
运行: python -m kb_pipeline.stages.asset_writer
"""


def main() -> None:
    # TODO(代码阶段): 实现资产落盘 + 数据库持久化 + created 投递
    print("kb_pipeline.stages.asset_writer skeleton: 待实现")


if __name__ == "__main__":
    main()
