// Package outbox — Transactional Outbox。
//
// Go 在「判重 + 创建 articles 行」的同一本地事务内写入 outbox_events 待发送事件,
// 由 relay 后台循环异步投递到 Kafka, 保证消息不丢失(本地事务提交即承诺最终投递)。
// 见 contracts/database/database_schema.md「outbox_events 事务发件箱表」与
// contracts/kafka/kafka_topics.md §3.1。
package outbox

import "time"

// Event 对应 outbox_events 一行(relay 扫描时用)。
type Event struct {
	ID         int64
	Topic      string
	MessageKey string
	Payload    []byte
	RetryCount int
}

// Source 是随 URL 入队的溯源信息(仅用于排查来源, Python 侧可忽略)。
type Source struct {
	Channel      string `json:"channel"`               // 固定 "feishu"
	ChatID       string `json:"chat_id,omitempty"`     // 来源群
	MessageID    string `json:"message_id,omitempty"`  // 来源消息
	SenderOpenID string `json:"sender_open_id,omitempty"` // 发送者 open_id
}

// submittedPayload 是投递到 submitted topic 的消息体(与契约 §3.1 对齐)。
type submittedPayload struct {
	ArticleID   string    `json:"article_id"` // uuid v4, 由 Go 生成, 即 articles.id
	URL         string    `json:"url"`        // 归一化后的 canonical URL
	RawURL      string    `json:"raw_url"`    // 用户原始输入
	UserID      string    `json:"user_id"`    // 飞书 open_id
	SubmittedAt time.Time `json:"submitted_at"`
	Source      Source    `json:"source"`
}

// EnqueueResult 描述一次 EnqueueURL 的结果。
type EnqueueResult struct {
	Enqueued  bool   // true=新建了 outbox 行(进入管道); false=去重被跳过
	ArticleID string // Enqueued=true 时生成的 article_id
	URL       string // 归一化后的 URL
	OutboxID  int64  // Enqueued=true 时的 outbox 行 id
}
