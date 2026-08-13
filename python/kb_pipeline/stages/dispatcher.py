"""URL Dispatcher stage(骨架占位)。

消费 {env}.kb-lib.article.submitted.v1, 更新文章状态(pending→fetching),
投递 {env}.kb-lib.article.fetch-requested.v1。
运行: python -m kb_pipeline.stages.dispatcher
"""


def main() -> None:
    # TODO(代码阶段): 实现 submitted → fetch-requested
    print("kb_pipeline.stages.dispatcher skeleton: 待实现")


if __name__ == "__main__":
    main()
