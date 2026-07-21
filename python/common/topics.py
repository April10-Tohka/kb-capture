"""Kafka topic 常量集中定义（与 Go go/internal/kafka/topics.go 双份，语言隔离但必须保持一致）。

所有 Python 消费者 / 生产者统一从本模块导入，**禁止在业务代码里写魔法字符串**，
避免与 Go 侧 topic 名不一致导致漂移。topic 名与 go/internal/kafka/topics.go 对齐：

    ARTICLE_TASKS         <-> TopicArticleTasks
    ARTICLE_TASKS_PROCESS <-> TopicArticleTasksProcess
    ARTICLE_TASKS_RETRY   <-> TopicArticleRetry
    ARTICLE_TASKS_DLQ     <-> TopicArticleDLQ
    ARTICLE_SYNC          <-> TopicArticleSync
    NOTES_SYNC_DLQ        <-> TopicNotesSyncDLQ
    FEISHU_RAG            <-> TopicFeishuRag
    FEISHU_RAG_RESULTS    <-> TopicFeishuRagResults
"""
from typing import Final

ARTICLE_TASKS: Final[str] = "article.tasks"
ARTICLE_TASKS_PROCESS: Final[str] = "article.tasks.process"
ARTICLE_TASKS_RETRY: Final[str] = "article.tasks.retry"
ARTICLE_TASKS_DLQ: Final[str] = "article.tasks.dlq"
ARTICLE_SYNC: Final[str] = "article.sync"
NOTES_SYNC_DLQ: Final[str] = "notes.sync.dlq"

# @机器人 RAG 问答(方案 A + A2: Kafka 往返, Go 管飞书 I/O)
FEISHU_RAG: Final[str] = "feishu.rag"                 # Go 双写 outbox → relay 投递 → worker_rag 消费
FEISHU_RAG_RESULTS: Final[str] = "feishu.rag.results" # worker_rag 回传结果 → Go 结果消费者 patch 飞书消息
