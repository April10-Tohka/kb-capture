"""原始 HTML 快照: data/raw/{sha256(url)[:16]}.html + .meta.json(见 docs §4)。

用 url 的 hash 前缀而非直接编码 URL, 避免特殊字符/超长路径问题。
.meta.json 与 .html 成对存在, 便于重跑提取逻辑而无需重新发请求。
仅依赖标准库, 便于单测。
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional


def snapshot_prefix(url: str) -> str:
    """url 的 sha256 前 16 位, 作为快照文件名前缀。"""
    return hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]


def html_path(url: str, raw_dir: str) -> Path:
    return Path(raw_dir) / f"{snapshot_prefix(url)}.html"


def meta_path(url: str, raw_dir: str) -> Path:
    return Path(raw_dir) / f"{snapshot_prefix(url)}.meta.json"


def save_snapshot(
    url: str, raw_dir: str, html: str, http_status: int, content_type: Optional[str]
) -> Path:
    """落盘 .html + .meta.json, 返回 .html 路径。目录不存在则创建。"""
    base = Path(raw_dir)
    base.mkdir(parents=True, exist_ok=True)
    hp = html_path(url, raw_dir)
    mp = meta_path(url, raw_dir)
    hp.write_text(html, encoding="utf-8")
    meta = {
        "url": url,
        "fetch_time": datetime.now(timezone.utc).isoformat(),
        "http_status": http_status,
        "content_type": content_type,
    }
    mp.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
    return hp


def load_snapshot(raw_html_path: str) -> tuple[str, dict]:
    """从 .html 路径读取正文 + 同名 .meta.json。"""
    hp = Path(raw_html_path)
    html = hp.read_text(encoding="utf-8")
    mp = hp.with_suffix(".meta.json")
    meta = json.loads(mp.read_text(encoding="utf-8")) if mp.exists() else {}
    return html, meta
