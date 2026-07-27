package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"feishu-gateway/internal/dedup"
)

// Service 编排"去重判定 + outbox 写入"在同一本地事务内完成(设计文档 §2.3 / §M3)。
type Service struct {
	pool        *pgxpool.Pool
	dedup       *dedup.Repository
	outbox      *Repository
	cooldownSec int
	topic       string
}

// NewService 构造 outbox 服务。topic 默认应传 kafkaio.TopicRagURLIngest。
func NewService(pool *pgxpool.Pool, cooldownSec int, topic string) *Service {
	return &Service{
		pool:        pool,
		dedup:       dedup.NewRepository(),
		outbox:      NewRepository(),
		cooldownSec: cooldownSec,
		topic:       topic,
	}
}

// EnqueueURL 是飞书 handler 调用的入口: 归一化 URL → 单事务内判重 + 写 outbox → 提交。
// 返回 EnqueueResult{Enqueued:true} 表示新建了 outbox 行; false 表示冷却期内被跳过。
func (s *Service) EnqueueURL(ctx context.Context, normalizedURL string, src Source) (EnqueueResult, error) {
	p := payload{
		URL:         normalizedURL,
		Priority:    5, // 默认 5, 预留字段, 暂不做差异化调度(设计文档 §1/§5)
		EnqueueTime: time.Now().UTC(),
		Source:      src,
	}
	payloadBytes, err := json.Marshal(p)
	if err != nil {
		return EnqueueResult{}, fmt.Errorf("outbox: marshal payload: %w", err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return EnqueueResult{}, fmt.Errorf("outbox: begin tx: %w", err)
	}
	defer tx.Rollback(ctx) // 提交成功后 Rollback 为 no-op

	should, err := s.dedup.ShouldEnqueue(ctx, tx, normalizedURL, s.cooldownSec)
	if err != nil {
		return EnqueueResult{}, fmt.Errorf("outbox: dedup: %w", err)
	}
	if !should {
		// 冷却期内: UPSERT 的 WHERE 挡住, 无行变更; 提交以释放 ON CONFLICT 持有的行锁。
		if err := tx.Commit(ctx); err != nil {
			return EnqueueResult{}, fmt.Errorf("outbox: commit (skip): %w", err)
		}
		slog.Info("url dedup skipped (within cooldown)", "url", normalizedURL)
		return EnqueueResult{Enqueued: false}, nil
	}

	id, err := s.outbox.Insert(ctx, tx, s.topic, normalizedURL, payloadBytes)
	if err != nil {
		return EnqueueResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return EnqueueResult{}, fmt.Errorf("outbox: commit: %w", err)
	}

	slog.Info("url enqueued (outbox pending)",
		"url", normalizedURL, "outbox_id", id, "chat_id", src.ChatID, "message_id", src.MessageID)
	return EnqueueResult{Enqueued: true, OutboxID: id}, nil
}

// Topic 返回当前 service 写入的 kafka topic(供 main 校验/日志)。
func (s *Service) Topic() string { return s.topic }
