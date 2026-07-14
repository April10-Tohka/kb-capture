// Package relay — Transactional Outbox 的投递器。
//
// 设计(见 docs/architecture.md §3): ingest 把任务写入 tasks + outbox 同事务落库,
// relay 周期性扫 outbox 中 status='pending' 的行, 按行里记录的 topic 投递到 Kafka,
// 成功后再把该行标为 sent。
//
// 崩溃安全: 若"投递成功但标 sent 前"崩溃, 重启后该行仍是 pending, 会被重投;
// 消费端靠 key(url_hash) 幂等去重, 因此重复投递无害。
package relay

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"kb-capture/internal/kafka"
	"kb-capture/internal/repo"
)

// Service 从 outbox 表读出 pending 记录, 投递到对应 Kafka topic, 再标记为 sent。
type Service struct {
	pool      *pgxpool.Pool
	q         *repo.Queries
	producer  *kafka.Producer
	batchSize int
	interval  time.Duration
}

// New 构造 relay 服务。producer 用于 PublishToTopic(按 outbox 记录的 topic 动态投递)。
func New(pool *pgxpool.Pool, producer *kafka.Producer, batchSize int, interval time.Duration) *Service {
	return &Service{
		pool:      pool,
		q:         repo.New(pool),
		producer:  producer,
		batchSize: batchSize,
		interval:  interval,
	}
}

// Run 阻塞运行, 直到 ctx 取消。由调用方在独立 goroutine 中启动。
func (s *Service) Run(ctx context.Context) {
	slog.Info("relay started", "interval", s.interval, "batch", s.batchSize)
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			slog.Info("relay stopped")
			return
		case <-ticker.C:
			s.tick(ctx)
		}
	}
}

func (s *Service) tick(ctx context.Context) {
	rows, err := s.q.ListPendingOutbox(ctx, int32(s.batchSize))
	if err != nil {
		slog.Error("relay list outbox failed", "err", err)
		return
	}
	if len(rows) == 0 {
		return
	}
	for _, ob := range rows {
		// 投递到该 outbox 行记录的 topic(ingest 写 article.tasks, 重试调度写 article.tasks)。
		if err := s.producer.PublishToTopic(ctx, ob.Topic, ob.Key, ob.Payload); err != nil {
			slog.Error("relay publish failed", "id", ob.ID, "topic", ob.Topic, "err", err)
			continue // 保持 pending, 下个 tick 重试
		}
		if err := s.q.MarkOutboxSent(ctx, ob.ID); err != nil {
			// 投递已成功但标 sent 失败: 下个 tick 会重投同一条, 消费端按 key 幂等去重。
			slog.Error("relay mark sent failed (will redeliver, consumer dedup by key)",
				"id", ob.ID, "err", err)
			continue
		}
		slog.Info("relay delivered", "id", ob.ID, "topic", ob.Topic, "key", ob.Key)
	}
}
