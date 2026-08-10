// Package kafkaio — Kafka 生产者封装(见设计文档 §2.5 / §M4)。
package kafkaio

// Topic 常量(与 contracts/kafka_topics.md 对齐, 唯一真相源)。
// Go 侧生产 rag.url.ingest(离线) + rag.query.request(在线问答);
// Go 侧消费 rag.query.response(Python 答案回传)。
const (
	TopicRagURLIngest     = "rag.url.ingest"
	TopicRagQueryRequest  = "rag.query.request"
	TopicRagQueryResponse = "rag.query.response"
)
