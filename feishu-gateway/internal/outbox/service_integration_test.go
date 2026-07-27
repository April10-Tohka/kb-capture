package outbox

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// 集成测试: 需要 PG_DSN 指向已应用 gateway schema 的 PostgreSQL(见 feishu-gateway/migrations/0001_init.sql)。
// 无 PG_DSN 时自动跳过, 保持默认 go test ./... 绿色。
//
// 运行示例(对着 deploy/ 的 compose):
//
//	PG_DSN="postgres://kbuser:kbpass@localhost:5432/kb_capture?sslmode=disable" \
//	go test -run TestEnqueueURL -v ./internal/outbox/
func skipIfNoPG(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("PG_DSN not set, skipping integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect pg: %v", err)
	}
	// 确保 schema 存在(幂等), 便于测试自给自足。
	_, err = pool.Exec(ctx, `
CREATE SCHEMA IF NOT EXISTS gateway;
CREATE TABLE IF NOT EXISTS gateway.url_seen (
    url TEXT PRIMARY KEY, first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now(), seen_count INT NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS gateway.outbox_events (
    id BIGSERIAL PRIMARY KEY, topic TEXT NOT NULL, message_key TEXT NOT NULL, payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending', retry_count INT NOT NULL DEFAULT 0, last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(), sent_at TIMESTAMPTZ);`)
	if err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	return pool
}

// TestEnqueueURLCooldown 验证冷却窗口去重 + outbox 原子写入(设计文档 §M3 验收)。
func TestEnqueueURLCooldown(t *testing.T) {
	pool := skipIfNoPG(t)
	defer pool.Close()

	ctx := context.Background()
	// 用时间戳后缀的唯一 URL, 避免污染既有数据。
	url := "https://test-integration.example.com/post/" + strconvI(time.Now().UnixNano())
	cleanup := func() {
		pool.Exec(ctx, "DELETE FROM gateway.outbox_events WHERE message_key=$1", url)
		pool.Exec(ctx, "DELETE FROM gateway.url_seen WHERE url=$1", url)
	}
	cleanup()
	defer cleanup()

	svc := NewService(pool, 86400, "rag.url.ingest") // 24h 冷却
	src := Source{Channel: "feishu", ChatID: "oc_test", MessageID: "om_test", SenderOpenID: "ou_test"}

	// 1) 首次入队: 应新建 outbox 行
	r1, err := svc.EnqueueURL(ctx, url, src)
	if err != nil {
		t.Fatalf("first enqueue: %v", err)
	}
	if !r1.Enqueued {
		t.Fatalf("first enqueue: expected Enqueued=true, got false")
	}

	// 2) 冷却期内再次入队: 应被跳过, 不产生新 outbox 行
	r2, err := svc.EnqueueURL(ctx, url, src)
	if err != nil {
		t.Fatalf("second enqueue: %v", err)
	}
	if r2.Enqueued {
		t.Fatalf("second enqueue within cooldown: expected Enqueued=false, got true")
	}
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM gateway.outbox_events WHERE message_key=$1", url).Scan(&n); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 outbox row after cooldown skip, got %d", n)
	}

	// 3) 把 last_enqueued_at 回拨到冷却期外, 再次入队: 应产生新 outbox 行
	if _, err := pool.Exec(ctx, "UPDATE gateway.url_seen SET last_enqueued_at = now() - interval '2 days' WHERE url=$1", url); err != nil {
		t.Fatalf("backdate: %v", err)
	}
	r3, err := svc.EnqueueURL(ctx, url, src)
	if err != nil {
		t.Fatalf("third enqueue: %v", err)
	}
	if !r3.Enqueued {
		t.Fatalf("third enqueue after cooldown: expected Enqueued=true, got false")
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM gateway.outbox_events WHERE message_key=$1", url).Scan(&n); err != nil {
		t.Fatalf("count outbox 2: %v", err)
	}
	if n != 2 {
		t.Fatalf("expected 2 outbox rows after re-enqueue, got %d", n)
	}
}

// strconvI 避免 import strconv 仅用于一处; 直接用 fmt 更省事, 但保持零额外导入。
func strconvI(v int64) string {
	const digits = "0123456789"
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = digits[v%10]
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
