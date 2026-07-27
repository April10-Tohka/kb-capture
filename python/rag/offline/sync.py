"""节点 4 + 5 — 同步飞书知识库 / 写 Obsidian（派生输出）。

飞书与 Obsidian 都是 PG(notes 表) 的派生副本，系统权威源仍是 PostgreSQL。
这里直接复用 worker/stages 里已验证的实现（d_push_feishu / e_write_obsidian），
它们不属于 online，复用不会破坏「offline 不复用 online 代码」的约束。

本模块只做薄封装 + 失败返回 None，状态回写交给 pipeline 调用方。
"""
from worker.stages.d_push_feishu import push_to_feishu
from worker.stages.e_write_obsidian import write_obsidian


def sync_feishu(title: str, markdown: str) -> str | None:
    """推到飞书知识库，成功返 URL/文档 id，失败返 None（调用方置 failed）。"""
    try:
        return push_to_feishu(title, markdown)
    except Exception as e:
        print(f"⚠️ 飞书知识库写入失败: {e}")
        return None


def sync_obsidian(title: str, markdown: str, tags: list, url: str, source: str = "web") -> str | None:
    """写本地 Obsidian，成功返文件路径，失败返 None（调用方置 failed）。"""
    try:
        return write_obsidian(title, markdown, tags, url, source)
    except Exception as e:
        print(f"⚠️ Obsidian 写入失败: {e}")
        return None
