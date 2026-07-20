package kafka

// Kafka topic 常量(分 topic 设计, key=url_hash)。
// 集中定义, Go 生产/relay/补偿 与 Python 消费端 共用, 避免魔法字符串漂移。
const (
	TopicArticleTasks       = "article.tasks"        // 主摄取(Go relay 投递, Python Porter 消费转发)
	TopicArticleTasksProcess = "article.tasks.process" // 真正干活的 topic(Porter 转发 + Retry 到期重投, Python Worker 消费)
	TopicArticleRetry   = "article.tasks.retry"  // 重试(Kafka topic 路径: Worker 失败发布, worker_retry 消费到期重投 process)
	TopicArticleDLQ     = "article.tasks.dlq"    // 死信(耗尽重试, 暂无人消费)
	TopicArticleSync    = "article.sync"         // 补偿同步(Go compensate 发, Python worker_sync 消费重推飞书/Obsidian)
	TopicNotesSyncDLQ   = "notes.sync.dlq"       // 同步死信(同步重试达上限, 暂无人消费)
	TopicFeishuCommands = "feishu.commands"      // 飞书命令路由(Go 检测命令转发, Python 消费路由+回复发飞书)
	TopicFeishuCommandsDLQ = "feishu.commands.dlq" // 命令死信(处理失败/毒消息, 暂无人消费)
)
