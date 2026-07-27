// Package outbox — Transactional Outbox: 与去重判定在同一本地事务内写入"待发送事件",
// 由 relay 后台循环异步投递到 Kafka(见设计文档 §2.3 / §M3)。
package outbox

import "time"

// Event 对应 gateway.outbox_events 一行(relay 扫描时用)。
type Event struct {
	ID         int64
	Topic      string
	MessageKey string
	Payload    []byte
	RetryCount int
}

// Source 是随 URL 入队的溯源信息(设计文档 §1 的 source 字段)。
// Python 侧可完全忽略, 仅用于排查"这个 URL 是谁在什么时间从哪个群丢进来的"。
type Source struct {
	Channel      string `json:"channel"`        // 固定 "feishu"
	ChatID       string `json:"chat_id,omitempty"`
	MessageID    string `json:"message_id,omitempty"`
	SenderOpenID string `json:"sender_open_id,omitempty"`
}

// payload 是写入 Kafka rag.url.ingest 的完整 value(设计文档 §1)。
// key = 归一化 url。Python 侧消费 {url, priority, enqueue_time}; source 为溯源扩展。
type payload struct {
	URL         string    `json:"url"`
	Priority    int       `json:"priority"`
	EnqueueTime time.Time `json:"enqueue_time"`
	Source      Source    `json:"source"`
}

// EnqueueResult 描述一次 EnqueueURL 的结果。
type EnqueueResult struct {
	Enqueued bool  // true=新建了 outbox 行; false=冷却期内被去重跳过
	OutboxID int64 // Enqueued=true 时的 outbox 行 id
}
