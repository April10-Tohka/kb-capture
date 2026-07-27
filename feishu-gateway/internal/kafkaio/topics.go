// Package kafkaio — Kafka 生产者封装(见设计文档 §2.5 / §M4)。
package kafkaio

// Topic 常量(与 contracts/kafka_topics.md 对齐, 唯一真相源)。
// Go 侧目前只生产 rag.url.ingest; 其余 rag.* topic 由 Python 侧 RAG 管道生产/消费。
const (
	TopicRagURLIngest = "rag.url.ingest"
)
