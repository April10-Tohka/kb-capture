"""Stage C — 落库 notes（Phase 5 的最终写动作）。

注意：persist 不自己开 session/提交，由调用方（process.py）在一个事务里
同时完成「写 notes + 置 tasks.status='done'」再提交，避免 notes 已写但
status 未更新的缝隙（崩溃重投时 notes 已存在，会安全跳过 A/B）。
"""
from common.repo_notes import insert_note
from common.repo_tasks import set_task_status


def persist(session, *, task_id, url: str, note: dict) -> None:
    """在传入的 session 内写 notes 并置 task done（调用方负责 commit）。"""
    insert_note(
        session,
        task_id=task_id,
        url=url,
        title=note.get("title"),
        markdown=note.get("markdown", ""),
        tags=note.get("tags", []),
        ai_summary=note.get("ai_summary"),
        my_thoughts=note.get("my_thoughts", ""),
        qa=note.get("qa", []),
    )
    set_task_status(session, task_id, "done")
