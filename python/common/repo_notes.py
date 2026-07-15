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
