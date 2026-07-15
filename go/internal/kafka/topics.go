package kafka

// Kafka topic 常量(分 topic 设计, key=url_hash)。
// 集中定义, Go 生产/relay/补偿 与 Python 消费端 共用, 避免魔法字符串漂移。
const (
	TopicArticleTasks = "article.tasks"       // 主摄取
	TopicArticleRetry = "article.tasks.retry" // 重试(Postgres 调度式, 由 relay/调度器重投)
	TopicArticleDLQ   = "article.tasks.dlq"   // 死信(耗尽重试)
	TopicArticleSync  = "article.sync"        // 补偿同步(Go 补偿任务发, Python 消费重推飞书/Obsidian)
	TopicFeishuCommands = "feishu.commands"    // 飞书命令路由(Go 检测命令转发, Python 消费路由+回复发飞书)
)
