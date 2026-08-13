// Package relay — Outbox 投递后台循环(见设计文档 §2.5 / §M5)。
//
// 双触发: 固定周期 ticker + outbox 写入后的 poke channel, 减少空轮询延迟。
// 每轮: BEGIN → FetchPending(LIMIT N, FOR UPDATE SKIP LOCKED) → 逐条 producer.Send
//   → MarkSent / MarkFailed(retry_count++, status 保持 pending) → COMMIT。
// 发送失败不丢弃、不放弃, 等下一轮重试(outbox 核心承诺: 最终一定投递成功)。
package relay

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"feishu-gateway/internal/kafkaio"
	"feishu-gateway/internal/outbox"
)

// Service 是 relay 后台循环。
type Service struct {
	pool      *pgxpool.Pool
	producer  *kafkaio.Producer
	outbox    *outbox.Repository
	batchSize int
	maxRetry  int
	interval  time.Duration
	poke      <-chan struct{}
}

// NewService 构造 relay 服务。poke 用于 outbox 写入后立即唤醒(relay.Run 之前可缓冲 1 个信号)。
func NewService(pool *pgxpool.Pool, producer *kafkaio.Producer, poke <-chan struct{}, batchSize, maxRetry int, interval time.Duration) *Service {
	return &Service{
		pool:      pool,
		producer:  producer,
		outbox:    outbox.NewRepository(),
		batchSize: batchSize,
		maxRetry:  maxRetry,
		interval:  interval,
		poke:      poke,
	}
}

// Run 阻塞直到 ctx 取消。每轮处理一批 pending outbox 行。
func (s *Service) Run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	slog.Info("relay loop started", "interval", s.interval, "batch", s.batchSize, "max_retry", s.maxRetry)
	for {
		select {
		case <-ctx.Done():
			slog.Info("relay loop stopped")
			return
		case <-ticker.C:
			s.processBatch(ctx)
		case <-s.poke:
			s.processBatch(ctx)
		}
	}
}

// processBatch 处理一批 pending 行。
//
// 事务持有时长: 用 batchCtx 限定上限(60s), 避免 Kafka 长期不可用时单批阻塞过久;
// 超时后未投递的行记 failed(下一轮重试), 保证事务最终提交、不长时间持锁。
// 个人项目单实例下 pending 行通常极少(每日几条), 健康时单批毫秒级完成。
func (s *Service) processBatch(ctx context.Context) {
	batchCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	tx, err := s.pool.Begin(batchCtx)
	if err != nil {
		slog.Error("relay: begin tx", "err", err)
		return
	}
	defer tx.Rollback(ctx) // 用原 ctx 回滚; 提交成功后为 no-op

	events, err := s.outbox.FetchPending(batchCtx, tx, s.batchSize)
	if err != nil {
		slog.Error("relay: fetch pending", "err", err)
		return
	}
	if len(events) == 0 {
		if err := tx.Commit(batchCtx); err != nil {
			slog.Error("relay: commit (empty)", "err", err)
		}
		return
	}

	for _, e := range events {
		if err := batchCtx.Err(); err != nil {
			slog.Warn("relay: batch context cancelled, remaining rows stay pending", "err", err)
			break
		}
		sendErr := s.producer.Send(batchCtx, e.Topic, e.MessageKey, e.Payload)
		if sendErr != nil {
			if mkErr := s.outbox.MarkFailed(batchCtx, tx, e.ID, sendErr.Error()); mkErr != nil {
				slog.Error("relay: mark failed", "outbox_id", e.ID, "err", mkErr)
			}
			if e.RetryCount+1 >= s.maxRetry {
				slog.Warn("relay: retry exhausted (keep pending, not dropping)",
					"outbox_id", e.ID, "url", e.MessageKey, "retry", e.RetryCount+1, "err", sendErr)
			} else {
				slog.Warn("relay: send failed, will retry",
					"outbox_id", e.ID, "url", e.MessageKey, "retry", e.RetryCount+1, "err", sendErr)
			}
			continue
		}
		if mkErr := s.outbox.MarkSent(batchCtx, tx, e.ID); mkErr != nil {
			slog.Error("relay: mark sent", "outbox_id", e.ID, "err", mkErr)
			continue
		}
		slog.Info("relay: outbox sent", "outbox_id", e.ID, "url", e.MessageKey, "topic", e.Topic)
	}

	if err := tx.Commit(batchCtx); err != nil {
		slog.Error("relay: commit", "err", err)
	}
}
