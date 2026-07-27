package kafkaio

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// Producer 封装一个 kafka-go Writer, 指向固定集群; 每条消息自带 topic(便于 relay 按行投递)。
//
// 可靠性配置(见设计文档 §2.5):
//   - RequiredAcks=All: 全副本 ack 才返回, relay 崩溃重发靠消费端(Python 内容 hash)去重兜底。
//   - Balancer=Hash: 同一 message_key 落到同一分区, 配合消费端按 url 顺序处理。
//   - 同步写(Async=false): Send 返回即已 ack, 便于 relay 标注 outbox=sent。
//
// 幂等性说明: kafka-go 的 Writer 未直接暴露 JVM producer 的 enable.idempotence 开关;
// 本项目的业务级去重由 outbox + 冷却窗口保证(设计文档 §2.3), Kafka 侧至少一次语义 +
// Python 内容 hash 比对共同实现"精确一次效果"。
type Producer struct {
	writer *kafka.Writer
}

// NewProducer 构造生产者。brokers 形如 []string{"localhost:9093"}。
// 注意: Writer 不预设 Topic(topic 仅作记录), 每条 Message 自带 Topic, 故 Send 可按行投递。
func NewProducer(brokers []string) *Producer {
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async:        false,
		// 单条发送的写入超时; 超时后 relay 记 failed, 下一轮重试, 避免 outbox 永久阻塞。
		WriteTimeout: 15 * time.Second,
	}
	return &Producer{writer: w}
}

// Send 发送一条消息到指定 topic, 以 key 分区。payload 为已序列化的 JSON。
func (p *Producer) Send(ctx context.Context, topic, key string, payload []byte) error {
	msg := kafka.Message{Topic: topic, Key: []byte(key), Value: payload}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafkaio: write topic=%s key=%s: %w", topic, key, err)
	}
	slog.Debug("kafka message sent", "topic", topic, "key", key, "bytes", len(payload))
	return nil
}

// Close 释放底层连接。
func (p *Producer) Close() error {
	return p.writer.Close()
}
