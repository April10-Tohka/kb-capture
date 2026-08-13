// Package kafkaio — Kafka 生产者与 topic 常量封装。
//
// Topic 常量与 contracts/kafka/kafka_topics.md 对齐(唯一真相源)。
// 命名规则: {env}.kb-lib.article.{event}.v1, env 前缀由 FormatTopic 注入。
// 严禁硬编码未在契约文档中定义的 topic 名。
package kafkaio

// Topic 后缀常量(不含 env 前缀)。
const (
	TopicSubmitted      = "kb-lib.article.submitted.v1"
	TopicFetchRequested = "kb-lib.article.fetch-requested.v1"
	TopicFetched        = "kb-lib.article.fetched.v1"
	TopicExtracted      = "kb-lib.article.extracted.v1"
	TopicProcessed      = "kb-lib.article.processed.v1"
	TopicCreated        = "kb-lib.article.created.v1"
	TopicRejected       = "kb-lib.article.rejected.v1"
)

// FormatTopic 返回带环境前缀的完整 topic 名, 如 dev.kb-lib.article.submitted.v1。
func FormatTopic(env, topic string) string {
	return env + "." + topic
}
