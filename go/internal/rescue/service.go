// Package rescue — outbox 补偿(救援)后台循环。
//
// 问题: submitted 消息投递进 Kafka 后若无消费者, 会因保留期(默认 7 天)被物理删除,
// 而 articles 仍停留在 pending, 造成"DB 有 pending、Kafka 无消息"的数据不一致。
//
// 方案(仅 Go 侧, 复用 outbox→relay 至少一次投递保证):
// 周期性扫描 status='pending' 且「最近一次投递已超过 rescueAfter」的文章
// (此时消息将死/已死), 从 outbox_events 读取原始 submitted payload 重新入队,
// 由 relay 重新投递, 使消息始终保持新鲜; Python 消费者上线后可立即消费(消费端幂等)。
package rescue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"kb-capture/gateway/internal/outbox"
)

// Service 是补偿(救援)后台循环。
type Service struct {
	pool        *pgxpool.Pool
	outbox      *outbox.Repository
	topic       string // submitted topic(含 env 前缀)
	interval    time.Duration
	rescueAfter time.Duration
}

// NewService 构造救援服务。topic 为 submitted 完整 topic 名, 由 main 注入。
func NewService(pool *pgxpool.Pool, topic string, interval, rescueAfter time.Duration) *Service {
	return &Service{
		pool:        pool,
		outbox:      outbox.NewRepository(),
		topic:       topic,
		interval:    interval,
		rescueAfter: rescueAfter,
	}
}

// Run 阻塞直到 ctx 取消。启动时先跑一次, 之后按 interval 周期扫描。
func (s *Service) Run(ctx context.Context) {
	slog.Info("rescue loop started", "interval", s.interval, "rescue_after", s.rescueAfter)
	s.Rescue(ctx)
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			slog.Info("rescue loop stopped")
			return
		case <-ticker.C:
			s.Rescue(ctx)
		}
	}
}

// article 是需要救援的 pending 文章(articles 行)。
type article struct {
	id, url, rawURL, userID string
	createdAt               time.Time
}

// stalePendingSQL 找出需救援的文章:
// status='pending' 且不存在「未投递的 outbox 行」或「rescueAfter 内的已投递行」。
// 存在 pending 行(relay 即将投递)或近期 sent 行(消息还活着)均跳过, 避免重复堆积。
const stalePendingSQL = `
SELECT a.id::text, a.url, a.raw_url, a.user_id, a.created_at
FROM articles a
WHERE a.status = 'pending'
  AND NOT EXISTS (
    SELECT 1 FROM outbox_events o
    WHERE o.message_key = a.id::text
      AND (o.status = 'pending' OR o.sent_at > now() - ($1 * interval '1 second'))
  )`

// Rescue 扫描并重新入队已过期的 pending 文章。
func (s *Service) Rescue(ctx context.Context) {
	rescueAfterSec := int(s.rescueAfter.Seconds())

	rows, err := s.pool.Query(ctx, stalePendingSQL, rescueAfterSec)
	if err != nil {
		slog.Error("rescue: query stale pending", "err", err)
		return
	}
	var articles []article
	for rows.Next() {
		var a article
		if err := rows.Scan(&a.id, &a.url, &a.rawURL, &a.userID, &a.createdAt); err != nil {
			slog.Error("rescue: scan", "err", err)
			rows.Close()
			return
		}
		articles = append(articles, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		slog.Error("rescue: rows", "err", err)
		return
	}

	for _, a := range articles {
		if err := s.rescueOne(ctx, a); err != nil {
			slog.Error("rescue: re-enqueue failed", "article_id", a.id, "err", err)
		}
	}
	if len(articles) > 0 {
		slog.Info("rescue: re-enqueued stale pending articles", "count", len(articles))
	}
}

// rescueOne 重新入队单篇文章: 优先复用 outbox 中的原始 payload, 否则用 articles 行重建。
func (s *Service) rescueOne(ctx context.Context, a article) error {
	payload, err := s.loadPayload(ctx, a)
	if err != nil {
		return err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("rescue: begin tx: %w", err)
	}
	defer tx.Rollback(ctx) // 提交成功后 Rollback 为 no-op

	id, err := s.outbox.Insert(ctx, tx, s.topic, a.id, payload)
	if err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("rescue: commit: %w", err)
	}

	slog.Info("rescue: re-enqueued submitted", "article_id", a.id, "url", a.url, "outbox_id", id)
	return nil
}

// loadPayload 读取该 article 最近一条 sent outbox 行的 payload; 没有则用 articles 行重建。
func (s *Service) loadPayload(ctx context.Context, a article) ([]byte, error) {
	const sql = `SELECT payload FROM outbox_events WHERE message_key=$1 AND status='sent' ORDER BY id DESC LIMIT 1`
	var payload []byte
	err := s.pool.QueryRow(ctx, sql, a.id).Scan(&payload)
	if err == nil {
		return payload, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("rescue: load payload: %w", err)
	}
	// 原始 payload 已不存在(如被清理) → 用 articles 行重建最小 submitted 消息(source 为空)
	return outbox.BuildSubmittedPayload(a.id, a.url, a.rawURL, a.userID, a.createdAt, outbox.Source{})
}
