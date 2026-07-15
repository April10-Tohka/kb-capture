"""notes 表写入（Phase 5 的 C 阶段落库）。

设计要点：
- task_id 是 UNIQUE 外键，故 INSERT 用 ON CONFLICT (task_id) DO NOTHING 兜底幂等。
- 调用方（process.py）在处理前会先查 note_exists_for_task 跳过已完成的 A/B，
  但并发/重投场景下仍靠 ON CONFLICT 兜底，绝不重复建行。
- qa_jsonb 用 CAST(:qa AS jsonb) 写入（psycopg 3 对 text 参数最稳）；
  tags 是 text[]，直接传 Python list 由 psycopg 适配。
"""
import json
from sqlalchemy import text
from sqlalchemy.orm import Session


def note_exists_for_task(session: Session, task_id) -> bool:
    row = session.execute(
        text("SELECT 1 FROM notes WHERE task_id = :id"), {"id": task_id}
    ).first()
    return row is not None


def get_note_sync_state(session: Session, task_id) -> dict | None:
    """取 notes 的标题/正文/标签与同步状态，供幂等跳过路径做派生输出补推（backfill/retry）。"""
    row = session.execute(
        text(
            "SELECT title, markdown, tags, sync_feishu_status, sync_obsidian_status "
            "FROM notes WHERE task_id = :id"
        ),
        {"id": task_id},
    ).first()
    if row is None:
        return None
    return {
        "title": row[0],
        "markdown": row[1],
        "tags": row[2] or [],
        "sync_feishu_status": row[3],
        "sync_obsidian_status": row[4],
    }


def insert_note(
    session: Session,
    *,
    task_id,
    url: str,
    title: str | None,
    markdown: str,
    tags: list,
    ai_summary: str | None,
    my_thoughts: str,
    qa: list,
) -> None:
    """插入一条笔记（结构化字段拆列）。幂等：task_id 冲突则忽略。"""
    qa_payload = json.dumps({"my_thoughts": my_thoughts or "", "qa": qa or []})
    session.execute(
        text(
            """
            INSERT INTO notes
                (task_id, title, source_url, markdown, tags, ai_summary, qa_jsonb)
            VALUES
                (:task_id, :title, :url, :markdown, :tags, :ai_summary, CAST(:qa AS jsonb))
            ON CONFLICT (task_id) DO NOTHING
            """
        ),
        {
            "task_id": task_id,
            "title": title,
            "url": url,
            "markdown": markdown,
            "tags": tags or [],
            "ai_summary": ai_summary,
            "qa": qa_payload,
        },
    )


def update_sync(
    session: Session,
    task_id,
    *,
    feishu_url: str | None = None,
    obsidian_path: str | None = None,
    sync_feishu_status: str | None = None,
    sync_obsidian_status: str | None = None,
) -> None:
    """回写 notes 的飞书/Obsidian 同步结果（Phase 6 派生输出）。仅更新传入的字段。

    sync_*_status 取值来自 sync_status 枚举：pending / success / failed。
    调用方（process.py）在 D/E 各自独立的短事务里调用本函数，失败不影响已落库笔记。
    """
    sets, params = [], {"task_id": task_id}
    if feishu_url is not None:
        sets.append("feishu_url = :feishu_url")
        params["feishu_url"] = feishu_url
    if obsidian_path is not None:
        sets.append("obsidian_path = :obsidian_path")
        params["obsidian_path"] = obsidian_path
    if sync_feishu_status is not None:
        sets.append("sync_feishu_status = :sync_feishu_status")
        params["sync_feishu_status"] = sync_feishu_status
    if sync_obsidian_status is not None:
        sets.append("sync_obsidian_status = :sync_obsidian_status")
        params["sync_obsidian_status"] = sync_obsidian_status
    if not sets:
        return
    session.execute(
        text(f"UPDATE notes SET {', '.join(sets)} WHERE task_id = :task_id"),
        params,
    )
