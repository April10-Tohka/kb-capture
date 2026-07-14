// Package scheduler — 重试调度器(Postgres 调度式重试)。
//
// 设计(见 docs/architecture.md §3): Kafka 无原生延迟, 因此用 Postgres 调度式重试。
// 当 Python 消费失败且还需重试时, 把 tasks.status 置为 'retry_scheduled' 并写 next_attempt_at
// (指数退避的延迟由 Python 计算)。本服务周期性扫出"已到期"的 retry_scheduled 任务,
// 在同一事务内: 写一条新 outbox 行(relay 会投递到 article.tasks) + 把任务翻回 pending。
//
// 这样重试走的仍是主摄取消费路径, Python 端无需为 retry topic 单独写逻辑;
// 已完成的阶段(A/B/C/F)靠 notes 状态幂等跳过, 不会重复建飞书文档 / 插向量。
// (拓扑里预留的 article.tasks.retry topic 暂未用于派发, 留给未来纯 Kafka backoff 策略。)
package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"kb-capture/internal/kafka"
	"kb-capture/internal/repo"
)

// Service 周期性扫描 tasks 中 status='retry_scheduled' 且 next_attempt_at<=now() 的任务,
// 写新 outbox(交给 relay 投递 article.tasks) 并把任务翻回 pending, 实现重试重投。
type Service struct {
	pool      *pgxpool.Pool
	q         *repo.Queries
	batchSize int
	interval  time.Duration
}

// New 构造重试调度服务。
func New(pool *pgxpool.Pool, batchSize int, interval time.Duration) *Service {
	return &Service{
		pool:      pool,
		q:         repo.New(pool),
		batchSize: batchSize,
		interval:  interval,
	}
}

// Run 阻塞运行, 直到 ctx 取消。由调用方在独立 goroutine 中启动。
func (s *Service) Run(ctx context.Context) {
	slog.Info("retry scheduler started", "interval", s.interval, "batch", s.batchSize)
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			slog.Info("retry scheduler stopped")
			return
		case <-ticker.C:
			s.tick(ctx)
		}
	}
}

func (s *Service) tick(ctx context.Context) {
	rows, err := s.q.ListDueRetryTasks(ctx, int32(s.batchSize))
	if err != nil {
		slog.Error("scheduler list due retries", "err", err)
		return
	}
	for _, t := range rows {
		if err := s.reenqueue(ctx, t); err != nil {
			slog.Error("scheduler reenqueue failed", "task_id", t.ID, "err", err)
			continue
		}
		slog.Info("scheduler reenqueued retry", "task_id", t.ID, "retry_count", t.RetryCount, "url", t.Url)
	}
}

// reenqueue 在同一事务内写新 outbox + 把任务翻回 pending。
// 任一步失败都回滚, 下个 tick 重试; 不会出现"任务已 pending 但 outbox 没写"的悬空态。
func (s *Service) reenqueue(ctx context.Context, t repo.ListDueRetryTasksRow) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	qtx := s.q.WithTx(tx)

	// 写新 outbox 行: relay 会把它投递到 article.tasks(与首次摄取同一消费路径)。
	if _, err := qtx.InsertOutbox(ctx, repo.InsertOutboxParams{
		Topic:   kafka.TopicArticleTasks,
		Key:     t.UrlHash,
		Payload: t.Payload,
		Status:  repo.OutboxStatusPending,
	}); err != nil {
		return err
	}
	// 任务翻回 pending, 等待消费端重新处理。
	if err := qtx.RequeueTask(ctx, t.ID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
