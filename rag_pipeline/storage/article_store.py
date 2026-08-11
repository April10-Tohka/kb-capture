"""Article Asset 目录组织(见 docs/temp.md §1/§14)。

Article Asset 结构:
    data/library/articles/{article_id}/
    ├── article.md
    ├── metadata.json
    └── snapshot/
        ├── raw.html
        └── meta.json

fetcher 阶段把 raw.html 落盘到 data/raw/(临时区), ArticleService 生成 article_id 后
用 migrate_snapshot 把 raw.html + meta.json 迁移(mv)到 article snapshot/ 目录。
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path


def article_dir(library_dir: str, article_id: str) -> Path:
    """Article Asset 根目录: {library_dir}/articles/{article_id}"""
    return Path(library_dir) / "articles" / article_id


def snapshot_dir(library_dir: str, article_id: str) -> Path:
    """snapshot 子目录: {article_dir}/snapshot"""
    return article_dir(library_dir, article_id) / "snapshot"


def create_article_dir(library_dir: str, article_id: str) -> Path:
    """创建 Article Asset 目录(含 snapshot/), 返回 article 根目录。已存在不报错。"""
    d = article_dir(library_dir, article_id)
    (d / "snapshot").mkdir(parents=True, exist_ok=True)
    return d


def migrate_snapshot(
    *, library_dir: str, article_id: str,
    src_raw_html: Path, src_meta_json: Path,
) -> tuple[Path, Path]:
    """把 fetcher 临时区(data/raw/)的 raw.html + meta.json 迁移(mv)到 article snapshot/。

    迁移后源文件不保留(对应 docs §15: 旧 data/raw/ 不保留)。
    返回 (dst_raw_html, dst_meta_json)。
    """
    sd = snapshot_dir(library_dir, article_id)
    sd.mkdir(parents=True, exist_ok=True)
    dst_html = sd / "raw.html"
    dst_meta = sd / "meta.json"
    shutil.move(str(src_raw_html), str(dst_html))
    shutil.move(str(src_meta_json), str(dst_meta))
    return dst_html, dst_meta


def write_article_md(library_dir: str, article_id: str, content: str) -> Path:
    """写 article.md, 返回路径。"""
    p = article_dir(library_dir, article_id) / "article.md"
    p.write_text(content, encoding="utf-8")
    return p


def write_metadata_json(library_dir: str, article_id: str, metadata: dict) -> Path:
    """写 metadata.json, 返回路径。"""
    p = article_dir(library_dir, article_id) / "metadata.json"
    p.write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding="utf-8")
    return p


def write_snapshot_meta(library_dir: str, article_id: str, meta: dict) -> Path:
    """写/重写 snapshot/meta.json(对齐 docs §12 字段), 返回路径。"""
    p = snapshot_dir(library_dir, article_id) / "meta.json"
    p.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    return p
