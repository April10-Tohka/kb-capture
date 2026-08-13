"""存储抽象(骨架占位)。

代码阶段将实现(默认本地 fs, 抽象后可换 S3):
- save_snapshot(article_id, raw_html, meta) → snapshot_path
- save_asset(article_id, article_md, metadata) → article_path
落盘布局见 docs/architecture.md §6。
"""

# TODO(代码阶段): 实现快照/资产落盘
