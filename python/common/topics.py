"""Kafka topic 常量集中定义（与 Go go/internal/kafka/topics.go 双份，语言隔离但必须保持一致）。

所有 Python 消费者 / 生产者统一从本模块导入，**禁止在业务代码里写魔法字符串**，
避免与 Go 侧 topic 名不一致导致漂移。topic 名与 go/internal/kafka/topics.go 对齐：

    ARTICLE_TASKS         <-> TopicArticleTasks
    ARTICLE_TASKS_PROCESS <-> TopicArticleTasksProcess
    ARTICLE_TASKS_RETRY   <-> TopicArticleRetry
    ARTICLE_TASKS_DLQ     <-> TopicArticleDLQ
    ARTICLE_SYNC          <-> TopicArticleSync
    NOTES_SYNC_DLQ        <-> TopicNotesSyncDLQ
    FEISHU_COMMANDS       <-> TopicFeishuCommands
    FEISHU_COMMANDS_DLQ   <-> TopicFeishuCommandsDLQ
"""
from typing import Final

ARTICLE_TASKS: Final[str] = "article.tasks"
ARTICLE_TASKS_PROCESS: Final[str] = "article.tasks.process"
ARTICLE_TASKS_RETRY: Final[str] = "article.tasks.retry"
ARTICLE_TASKS_DLQ: Final[str] = "article.tasks.dlq"
ARTICLE_SYNC: Final[str] = "article.sync"
NOTES_SYNC_DLQ: Final[str] = "notes.sync.dlq"
FEISHU_COMMANDS: Final[str] = "feishu.commands"
FEISHU_COMMANDS_DLQ: Final[str] = "feishu.commands.dlq"
