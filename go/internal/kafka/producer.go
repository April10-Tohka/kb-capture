// Package kafka — Kafka 生产者封装(kafka-go)。
// 设计要点(见 docs/architecture.md §3):
//   - Balancer=Hash => 同一 url_hash(key) 落到同一分区, 配合消费端幂等去重。
//   - RequiredAcks=All => 全副本 ack 才返回, relay 崩溃重发靠消费端 url_hash 去重兜底。
//   - 同步写(Async=false) => Publish 返回即已 ack, 便于 relay 标注 outbox=sent。
package kafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/segmentio/kafka-go"
)

// Producer 封装一个指向固定 topic 的 Writer。
type Producer struct {
	writer *kafka.Writer
	topic  string
}

// NewProducer 构造生产者。brokers 形如 []string{"localhost:9092"}。
// 注意: Writer 不预设 Topic(topic 仅存于 struct), 每条 Message 自行带 Topic,
// 这样 Publish(固定 topic) 与 PublishToTopic(显式覆盖 topic) 才能共用同一 Writer。
// kafka-go 不允许 Writer 与 Message 同时设 Topic(会报
// "Topic must not be specified for both Writer and Message")。
func NewProducer(brokers []string, topic string) *Producer {
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}
	return &Producer{writer: w, topic: topic}
}

// Publish 发送一条以 key(=url_hash) 分区的消息(固定 topic)。
func (p *Producer) Publish(ctx context.Context, key string, value []byte) error {
	msg := kafka.Message{Topic: p.topic, Key: []byte(key), Value: value}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka write topic=%s: %w", p.topic, err)
	}
	slog.Debug("kafka message published", "topic", p.topic, "key", key)
	return nil
}

// PublishToTopic 发送一条显式指定 topic 的消息(覆盖 struct 的固定 topic)。
// relay 用它在同一生产者上把不同 outbox 行投递到各自记录的 topic,
// 而不必每个 topic 建一个 Writer。因 Writer 不预设 Topic, 此处 msg.Topic 即为有效目标。
func (p *Producer) PublishToTopic(ctx context.Context, topic, key string, value []byte) error {
	msg := kafka.Message{Topic: topic, Key: []byte(key), Value: value}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka write topic=%s: %w", topic, err)
	}
	slog.Debug("kafka message published", "topic", topic, "key", key)
	return nil
}

// Close 释放底层连接。
func (p *Producer) Close() error {
	return p.writer.Close()
}
