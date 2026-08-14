// Package outbox — 编排「URL 归一化 + 冷却判重 + 建 articles 行 + 写 outbox」。
//
// EnqueueURL 是网关入队入口: 归一化 → 单事务内「url_seen 冷却判重 + 重复文章检查 +
// 建 articles 行 + 写 outbox_events」, 提交后即承诺消息最终投递(relay 后台执行)。
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"kb-capture/gateway/internal/dedup"
	"kb-capture/gateway/internal/urlx"
)

// Service 编排"判重 + 建文章行 + 写 outbox"在同一本地事务内完成。
type Service struct {
	pool        *pgxpool.Pool
	dedup       *dedup.Repository
	outbox      *Repository
	cooldownSec int
	topic       string // 完整 topic 名(含 env 前缀), 如 dev.kb-lib.article.submitted.v1
}

// NewService 构造 outbox 服务。
func NewService(pool *pgxpool.Pool, cooldownSec int, topic string) *Service {
	return &Service{
		pool:        pool,
		dedup:       dedup.NewRepository(),
		outbox:      NewRepository(),
		cooldownSec: cooldownSec,
		topic:       topic,
	}
}

// EnqueueURL 是网关入队入口: 归一化 URL → 判重 → 建文章行 + 写 outbox(单事务)。
// 返回 EnqueueResult{Enqueued:true} 表示进入管道; false 表示被去重跳过。
func (s *Service) EnqueueURL(ctx context.Context, rawURL string, userID string, src Source) (EnqueueResult, error) {
	normalized, err := urlx.Normalize(rawURL)
	if err != nil {
		return EnqueueResult{}, fmt.Errorf("outbox: normalize url: %w", err)
	}

	articleID := uuid.NewString()
	payloadBytes, err := BuildSubmittedPayload(articleID, normalized, rawURL, userID, time.Now().UTC(), src)
	if err != nil {
		return EnqueueResult{}, fmt.Errorf("outbox: marshal payload: %w", err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return EnqueueResult{}, fmt.Errorf("outbox: begin tx: %w", err)
	}
	defer tx.Rollback(ctx) // 提交成功后 Rollback 为 no-op

	// 1) 冷却窗口去重(url_seen)
	should, err := s.dedup.ShouldEnqueue(ctx, tx, normalized, s.cooldownSec)
	if err != nil {
		return EnqueueResult{}, err
	}
	if !should {
		if err := tx.Commit(ctx); err != nil {
			return EnqueueResult{}, fmt.Errorf("outbox: commit (cooldown skip): %w", err)
		}
		slog.Info("url dedup skipped (within cooldown)", "url", normalized)
		return EnqueueResult{Enqueued: false, URL: normalized}, nil
	}

	// 2) 该 URL 已存在文章(任意状态) → 跳过, 防止重复资产(articles.uk_url 兜底)
	exists, err := s.outbox.ArticleExistsByURL(ctx, tx, normalized)
	if err != nil {
		return EnqueueResult{}, err
	}
	if exists {
		if err := tx.Commit(ctx); err != nil {
			return EnqueueResult{}, fmt.Errorf("outbox: commit (duplicate article): %w", err)
		}
		slog.Info("url skipped (article already exists)", "url", normalized)
		return EnqueueResult{Enqueued: false, URL: normalized}, nil
	}

	// 3) 同一事务内: 建 articles 行 + 写 outbox 行
	if err := s.outbox.InsertArticle(ctx, tx, articleID, normalized, rawURL, userID); err != nil {
		// 并发重复提交时 uk_url 唯一索引冲突 → 视为"已存在文章", 不报错
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			slog.Info("url skipped (concurrent duplicate article)", "url", normalized)
			return EnqueueResult{Enqueued: false, URL: normalized}, nil
		}
		return EnqueueResult{}, err
	}
	id, err := s.outbox.Insert(ctx, tx, s.topic, articleID, payloadBytes)
	if err != nil {
		return EnqueueResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return EnqueueResult{}, fmt.Errorf("outbox: commit: %w", err)
	}

	slog.Info("url enqueued (outbox pending)",
		"url", normalized, "article_id", articleID, "outbox_id", id)
	return EnqueueResult{Enqueued: true, ArticleID: articleID, URL: normalized, OutboxID: id}, nil
}

// BuildSubmittedPayload 构造 submitted 事件消息体(与 contracts/kafka/kafka_topics.md §3.1 对齐)。
// 补偿(rescue)重放原始消息时复用同一构造逻辑。
func BuildSubmittedPayload(articleID, url, rawURL, userID string, submittedAt time.Time, src Source) ([]byte, error) {
	return json.Marshal(submittedPayload{
		ArticleID:   articleID,
		URL:         url,
		RawURL:      rawURL,
		UserID:      userID,
		SubmittedAt: submittedAt,
		Source:      src,
	})
}
