"""Phase 9: feishu.commands 幂等去重表 processed_commands 的读写。

用途：命令路由消费者按 message_id(飞书消息 id / Kafka key) 去重，
确保 earliest 重放或崩溃前未提交 offset 时，不向飞书群重复发送答案。
"""
from sqlalchemy import text
from sqlalchemy.orm import Session


def ensure_processed_commands(session: Session) -> None:
    """启动时确保幂等表存在（防御：即使迁移 0005 未跑也不至于让 router 静默崩溃）。

    使用 CREATE TABLE IF NOT EXISTS，幂等可重复调用；与 0005 迁移表结构保持一致。
    """
    session.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS processed_commands (
              message_id  text PRIMARY KEY,
              chat_id     text,
              command     text,
              args        text,
              status      text NOT NULL DEFAULT 'done',
              error       text,
              created_at  timestamptz NOT NULL DEFAULT now()
            )
            """
        )
    )
    session.commit()


def command_already_processed(session: Session, message_id: str) -> bool:
    """该 message_id 是否已处理过（无论成功/失败都算，避免重复发或重复进 DLQ）。"""
    row = session.execute(
        text("SELECT 1 FROM processed_commands WHERE message_id = :mid"),
        {"mid": message_id},
    ).first()
    return row is not None


def mark_command_processed(
    session: Session,
    message_id: str,
    *,
    chat_id: str | None = None,
    command: str | None = None,
    args: str | None = None,
    status: str = "done",
    error: str | None = None,
) -> None:
    """插入/更新一条命令处理记录（幂等去重依据）。已存在则更新状态。"""
    session.execute(
        text(
            """
            INSERT INTO processed_commands (message_id, chat_id, command, args, status, error)
            VALUES (:mid, :chat_id, :command, :args, :status, :error)
            ON CONFLICT (message_id) DO UPDATE SET
                status = EXCLUDED.status,
                error  = EXCLUDED.error,
                created_at = now()
            """
        ),
        {
            "mid": message_id,
            "chat_id": chat_id,
            "command": command,
            "args": args,
            "status": status,
            "error": error,
        },
    )
