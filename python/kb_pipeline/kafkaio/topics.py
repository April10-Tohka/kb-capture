"""Kafka topic 常量 —— 与 contracts/kafka/kafka_topics.md 对齐(唯一真相源)。

命名规则: {env}.kb-lib.article.{event}.v1, env 前缀由 format_topic 注入。
严禁硬编码未在契约文档中定义的 topic 名。
"""

# 业务 topic 后缀(不含 env 前缀)
TOPIC_SUBMITTED = "kb-lib.article.submitted.v1"
TOPIC_FETCH_REQUESTED = "kb-lib.article.fetch-requested.v1"
TOPIC_FETCHED = "kb-lib.article.fetched.v1"
TOPIC_EXTRACTED = "kb-lib.article.extracted.v1"
TOPIC_PROCESSED = "kb-lib.article.processed.v1"
TOPIC_CREATED = "kb-lib.article.created.v1"
TOPIC_REJECTED = "kb-lib.article.rejected.v1"

# 有 DLQ 的 topic; rejected 为终结态判定, 无 DLQ
_TOPICS_WITH_DLQ = (
    TOPIC_SUBMITTED,
    TOPIC_FETCH_REQUESTED,
    TOPIC_FETCHED,
    TOPIC_EXTRACTED,
    TOPIC_PROCESSED,
    TOPIC_CREATED,
)


def dlq_name(topic: str) -> str:
    """返回对应 topic 的死信队列名(追加 .dlq 后缀)。"""
    if topic not in _TOPICS_WITH_DLQ:
        raise ValueError(f"topic 无 DLQ: {topic}")
    return f"{topic}.dlq"


def format_topic(env: str, topic: str) -> str:
    """返回带环境前缀的完整 topic 名, 如 dev.kb-lib.article.submitted.v1。"""
    return f"{env}.{topic}"
