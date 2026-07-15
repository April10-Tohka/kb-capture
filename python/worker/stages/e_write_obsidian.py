"""Stage E — 写本地 Obsidian 仓库（派生输出）。

移植自 main.py 的 save_to_obsidian：清掉文件名非法字符后写 .md。
额外在正文前注入 Obsidian frontmatter(title/url/tags/date/source)，
便于在 Obsidian 里检索与反链；正文保持 Gemini 产出的 Markdown 不变。

飞书 Wiki 与 Obsidian 都是 PG(notes 表) 的派生副本，系统权威源仍是 PostgreSQL。
未配置 OBSIDIAN_DIR → write_obsidian 返回 None（调用方跳过，不报错）。
"""
import os
import re
from datetime import datetime

from common.config import OBSIDIAN_DIR


def _build_obsidian_md(
    title: str, markdown: str, tags: list, url: str, source: str
) -> str:
    """在 Gemini 产出的 Markdown 前注入 Obsidian frontmatter。"""
    tag_list = ", ".join(tags) if tags else ""
    front = (
        "---\n"
        f"title: {title}\n"
        f'url: "{url}"\n'
        f'source: "{source}"\n'
        f"tags: [{tag_list}]\n"
        f"date: {datetime.now().strftime('%Y-%m-%d')}\n"
        "---\n\n"
    )
    return front + markdown


def write_obsidian(
    title: str, markdown: str, tags: list, url: str, source: str = "web"
) -> str | None:
    """写笔记到本地 Obsidian 目录，返回文件绝对路径；未配置目录则返 None。"""
    if not OBSIDIAN_DIR:
        print("⚠️ 未配置 OBSIDIAN_DIR，跳过 Obsidian 写入。")
        return None

    os.makedirs(OBSIDIAN_DIR, exist_ok=True)

    # 替换掉 Windows/Mac 文件系统中不允许的特殊字符
    safe_title = re.sub(r'[\\/*?:"<>|\n\r]', "", title or "").strip()
    if not safe_title:
        safe_title = f"未命名笔记_{datetime.now().strftime('%Y%m%d%H%M%S')}"

    file_path = os.path.join(OBSIDIAN_DIR, f"{safe_title}.md")
    content = _build_obsidian_md(title or safe_title, markdown, tags or [], url, source)
    with open(file_path, "w", encoding="utf-8") as f:
        f.write(content)
    print(f"✅ Obsidian 笔记已写入: {file_path}")
    return file_path
