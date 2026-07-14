package kafka

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"
)

// ConsumeProbe 用临时消费组从 topic 读一条消息, 仅用于 Phase 1 连通性自测。
// 生产路径(relay)不消费, 故此函数不进入主流程。
func ConsumeProbe(ctx context.Context, brokers []string, topic, groupID string, timeout time.Duration) (kafka.Message, error) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       topic,
		GroupID:     groupID,
		StartOffset: kafka.FirstOffset,
	})
	defer r.Close()

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return r.ReadMessage(ctx)
}
