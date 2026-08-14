// Package kafkaio — Kafka 生产者封装(基于 sarama 同步生产者)。
//
// Send 同步发送(返回即已确认), 供 outbox relay 投递消息使用。
// topic 常量见 topics.go, 与 contracts/kafka/kafka_topics.md 对齐。
package kafkaio

import (
	"context"
	"fmt"

	"github.com/IBM/sarama"
)

// Producer 是 sarama 同步生产者封装。
type Producer struct {
	sync sarama.SyncProducer
}

// NewProducer 构造同步生产者。
func NewProducer(brokers []string) (*Producer, error) {
	cfg := sarama.NewConfig()
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Return.Successes = true
	cfg.Producer.Partitioner = sarama.NewHashPartitioner // key=article_id, 同一文章有序

	p, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		return nil, fmt.Errorf("kafkaio: new producer: %w", err)
	}
	return &Producer{sync: p}, nil
}

// Send 同步发送一条消息(key 用于分区路由)。
func (p *Producer) Send(_ context.Context, topic, key string, payload []byte) error {
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(payload),
	}
	if _, _, err := p.sync.SendMessage(msg); err != nil {
		return fmt.Errorf("kafkaio: send %s: %w", topic, err)
	}
	return nil
}

// Close 关闭生产者。
func (p *Producer) Close() error { return p.sync.Close() }
