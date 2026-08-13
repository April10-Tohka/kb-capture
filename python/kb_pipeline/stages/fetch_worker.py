"""Fetch Worker stage(骨架占位)。

消费 {env}.kb-lib.article.fetch-requested.v1, 抓取网页并落盘快照:
- 有效: 投递 {env}.kb-lib.article.fetched.v1(携带 snapshot_path)
- 无效(登录墙/JS 空页等): 投递 {env}.kb-lib.article.rejected.v1
运行: python -m kb_pipeline.stages.fetch_worker
"""


def main() -> None:
    # TODO(代码阶段): 实现抓取 + 快照落盘 + fetched/rejected 判定
    print("kb_pipeline.stages.fetch_worker skeleton: 待实现")


if __name__ == "__main__":
    main()
