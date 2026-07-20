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
            "SELECT title, markdown, tags, sync_feishu_status, sync_obsidian_status, rag_status "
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
        "rag_status": row[5],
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


def get_note_by_id(session: Session, note_id) -> dict | None:
    """按 notes.id 取一篇笔记的同步重推原料（worker_sync 用）。

    返回 notes.id / title / markdown / tags / source_url / 两同步状态 / 两尝试次数。
    """
    row = session.execute(
        text(
            "SELECT id, title, markdown, tags, source_url, "
            "sync_feishu_status, sync_obsidian_status, "
            "sync_feishu_attempts, sync_obsidian_attempts "
            "FROM notes WHERE id = :nid"
        ),
        {"nid": note_id},
    ).first()
    if row is None:
        return None
    return {
        "id": row[0],
        "title": row[1],
        "markdown": row[2] or "",
        "tags": row[3] or [],
        "source_url": row[4] or "",
        "sync_feishu_status": row[5],
        "sync_obsidian_status": row[6],
        "sync_feishu_attempts": row[7] or 0,
        "sync_obsidian_attempts": row[8] or 0,
    }


def update_sync_by_note_id(
    session: Session,
    note_id,
    *,
    feishu_url: str | None = None,
    obsidian_path: str | None = None,
    sync_feishu_status: str | None = None,
    sync_obsidian_status: str | None = None,
) -> None:
    """回写 notes 的飞书/Obsidian 同步结果，按 notes.id 定位（worker_sync 用）。仅更新传入字段。"""
    sets, params = [], {"note_id": note_id}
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
        text(f"UPDATE notes SET {', '.join(sets)} WHERE id = :note_id"),
        params,
    )


def increment_sync_feishu_attempt(session: Session, note_id) -> int:
    """sync_feishu_attempts += 1 并返回新值（worker_sync 失败计数用）。"""
    row = session.execute(
        text(
            "UPDATE notes SET sync_feishu_attempts = sync_feishu_attempts + 1 "
            "WHERE id = :nid RETURNING sync_feishu_attempts"
        ),
        {"nid": note_id},
    ).first()
    return row[0] if row else 0


def increment_sync_obsidian_attempt(session: Session, note_id) -> int:
    """sync_obsidian_attempts += 1 并返回新值（worker_sync 失败计数用）。"""
    row = session.execute(
        text(
            "UPDATE notes SET sync_obsidian_attempts = sync_obsidian_attempts + 1 "
            "WHERE id = :nid RETURNING sync_obsidian_attempts"
        ),
        {"nid": note_id},
    ).first()
    return row[0] if row else 0


def get_note_for_rag(session: Session, task_id) -> dict | None:
    """取一篇笔记的切片原料（Phase 7 用）：markdown / qa / ai_summary / 标题 / 标签 / 链接。

    返回 dict 含 note 自身 uuid(id)、task_id、title、source_url、tags、markdown、qa(list)、ai_summary。
    qa_jsonb 存的是 {"my_thoughts":..., "qa":[...]} 结构，这里抽出 qa 列表。
    """
    row = session.execute(
        text(
            "SELECT id, task_id, title, source_url, tags, markdown, qa_jsonb, ai_summary "
            "FROM notes WHERE task_id = :id"
        ),
        {"id": task_id},
    ).first()
    if row is None:
        return None
    raw_qa = row[6]
    if isinstance(raw_qa, str):
        try:
            raw_qa = json.loads(raw_qa)
        except json.JSONDecodeError:
            raw_qa = {}
    if isinstance(raw_qa, dict):
        qa = raw_qa.get("qa", []) or []
    elif isinstance(raw_qa, list):
        qa = raw_qa
    else:
        qa = []
    return {
        "id": row[0],
        "task_id": row[1],
        "title": row[2],
        "source_url": row[3],
        "tags": row[4] or [],
        "markdown": row[5] or "",
        "qa": qa,
        "ai_summary": row[7] or "",
    }


def replace_chunks(session: Session, note_id, chunks: list) -> None:
    """整篇重建分块（Phase 7 幂等）：先删旧行，再插新行。

    chunks: list[dict]{chunk_index, chunk_type, heading, content, qdrant_id}
    qdrant_id 唯一索引保证即使并发也不会出现重复行。
    """
    session.execute(text("DELETE FROM chunks WHERE note_id = :nid"), {"nid": note_id})
    for c in chunks:
        session.execute(
            text(
                """
                INSERT INTO chunks
                    (note_id, chunk_index, chunk_type, heading, content, qdrant_id)
                VALUES
                    (:note_id, :chunk_index, :chunk_type, :heading, :content, :qdrant_id)
                """
            ),
            {
                "note_id": note_id,
                "chunk_index": c["chunk_index"],
                "chunk_type": c["chunk_type"],
                "heading": c.get("heading", ""),
                "content": c["content"],
                "qdrant_id": c["qdrant_id"],
            },
        )


def set_rag_status(session: Session, task_id, status: str) -> None:
    """回写 notes.rag_status（pending/success/failed）。"""
    session.execute(
        text("UPDATE notes SET rag_status = :s WHERE task_id = :id"),
        {"s": status, "id": task_id},
    )


def list_notes(session: Session, limit: int = 20) -> list:
    """列出最近笔记（Phase 8 CLI 用）：title / source_url / tags / 各同步状态 / rag_status。"""
    rows = session.execute(
        text(
            "SELECT title, source_url, tags, sync_feishu_status, "
            "sync_obsidian_status, rag_status, created_at "
            "FROM notes ORDER BY created_at DESC NULLS LAST LIMIT :lim"
        ),
        {"lim": limit},
    ).fetchall()
    return [
        {
            "title": r[0],
            "source_url": r[1],
            "tags": r[2] or [],
            "sync_feishu_status": r[3],
            "sync_obsidian_status": r[4],
            "rag_status": r[5],
            "created_at": str(r[6]) if r[6] is not None else None,
        }
        for r in rows
    ]


def get_note_brief(session: Session, note_id) -> tuple | None:
    """取笔记简要信息（title, source_url, tags），供检索命中补全与命令路由使用。"""
    r = session.execute(
        text("SELECT title, source_url, tags FROM notes WHERE id = :id"),
        {"id": note_id},
    ).first()
    if r is None:
        return None
    return (r[0], r[1], r[2] or [])
