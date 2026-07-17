"""tasks 表查询/状态推进。

关键：Go 投递到 Kafka 的 payload 只含 url/source（见 go/internal/ingest/ingest.go 的 Meta），
Kafka message 的 key 才是 url_hash。消费端据此反查 tasks 表拿 task_id，
因为 notes.task_id 是 UNIQUE 外键，落库 notes 必须有它。
"""
from sqlalchemy import text
from sqlalchemy.orm import Session


def get_task_by_url_hash(session: Session, url_hash: str) -> dict | None:
    """用 Kafka message key(url_hash) 反查 tasks 行，返回 {id, url, source}。"""
    row = session.execute(
        text("SELECT id, url, source FROM tasks WHERE url_hash = :h"),
        {"h": url_hash},
    ).mappings().first()
    return dict(row) if row else None


def set_task_status(
    session: Session, task_id, status: str, error: str | None = None
) -> None:
    """推进任务生命周期状态（processing / done / failed / dead）。"""
    session.execute(
        text(
            "UPDATE tasks SET status = :s, last_error = :e, updated_at = now() "
            "WHERE id = :id"
        ),
        {"s": status, "e": error, "id": task_id},
    )


def increment_retry_count(session: Session, task_id) -> int:
    """递增 tasks.retry_count 并返回新值（Phase 9 重试上限判定用）。"""
    row = session.execute(
        text(
            "UPDATE tasks SET retry_count = retry_count + 1, updated_at = now() "
            "WHERE id = :id RETURNING retry_count"
        ),
        {"id": task_id},
    ).scalar()
    return row or 0
