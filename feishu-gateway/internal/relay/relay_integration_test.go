package relay

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"feishu-gateway/internal/kafkaio"
)

// 集成测试: 同时需要 PG_DSN(已应用 gateway schema) 与 KAFKA_BOOTSTRAP。
// 缺任一即跳过, 保持默认 go test ./... 绿色。
//
// 运行示例(对着 deploy/ 的 compose, Kafka EXTERNAL 在 9093):
//
//	PG_DSN="postgres://kbuser:kbpass@localhost:5432/kb_capture?sslmode=disable" \
//	KAFKA_BOOTSTRAP=localhost:9093 \
//	go test -run TestRelay -v ./internal/relay/
func skipIfNoInfra(t *testing.T) (*pgxpool.Pool, *kafkaio.Producer, string) {
	t.Helper()
	dsn := os.Getenv("PG_DSN")
	bootstrap := os.Getenv("KAFKA_BOOTSTRAP")
	if dsn == "" || bootstrap == "" {
		t.Skip("PG_DSN/KAFKA_BOOTSTRAP not set, skipping integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect pg: %v", err)
	}
	return pool, kafkaio.NewProducer([]string{bootstrap}), bootstrap
}

// TestRelayDeliversPending 验证 relay 把 pending outbox 行投递到 Kafka 并标记 sent(§M5 验收)。
func TestRelayDeliversPending(t *testing.T) {
	pool, producer, bootstrap := skipIfNoInfra(t)
	defer pool.Close()
	defer producer.Close()

	ctx := context.Background()
	topic := kafkaio.TopicRagURLIngest
	url := fmt.Sprintf("https://test-relay.example.com/p/%d", time.Now().UnixNano())
	cleanup := func() {
		pool.Exec(ctx, "DELETE FROM gateway.outbox_events WHERE message_key=$1", url)
		pool.Exec(ctx, "DELETE FROM gateway.url_seen WHERE url=$1", url)
	}
	cleanup()
	defer cleanup()

	// 直接插一条 pending outbox 行模拟"飞书已入队"。
	_, err := pool.Exec(ctx, `INSERT INTO gateway.outbox_events (topic, message_key, payload, status)
VALUES ($1, $2, '{"url":"' || $2 || '","priority":5}'::jsonb, 'pending')`, topic, url)
	if err != nil {
		t.Fatalf("seed outbox: %v", err)
	}

	// 跑一轮 relay 处理(processBatch 为同包未导出方法, 可直接调用)。
	poke := make(chan struct{}, 1)
	svc := NewService(pool, producer, poke, 10, 5, 50*time.Millisecond)
	svc.processBatch(ctx)

	// 校验 outbox 行变 sent。
	var status string
	if err := pool.QueryRow(ctx, "SELECT status FROM gateway.outbox_events WHERE message_key=$1 ORDER BY id DESC LIMIT 1", url).Scan(&status); err != nil {
		t.Fatalf("read status: %v", err)
	}
	if status != "sent" {
		t.Fatalf("expected status=sent, got %s", status)
	}

	// 校验 Kafka 侧能消费到该消息(key=url)。
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{bootstrap},
		Topic:       topic,
		GroupID:     fmt.Sprintf("relay-test-%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset,
	})
	defer r.Close()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		m, err := r.ReadMessage(cctx)
		cancel()
		if err != nil {
			continue
		}
		if string(m.Key) == url {
			return // 成功
		}
	}
	t.Fatalf("kafka did not receive message with key=%s within timeout", url)
}
