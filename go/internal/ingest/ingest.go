// Package ingest — 将飞书消息里的 URL 变成"不丢的任务":
// 参数校验 + url_hash 去重 + Transactional Outbox(tasks + outbox 同事务落库)。
// 推 Kafka 由 Phase 4 的 relay 从 outbox 表读出后投递, 本包只负责写库。
package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"kb-capture/internal/kafka"
	"kb-capture/internal/repo"
	"kb-capture/internal/validate"
)

// Meta 是随任务持久化的飞书消息上下文, 便于后续重放 / 排查。
type Meta struct {
	URL       string `json:"url"`
	ChatID    string `json:"chat_id,omitempty"`
	ChatType  string `json:"chat_type,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	Source    string `json:"source,omitempty"`
}

// Result 描述一次 Submit 的结果。
type Result struct {
	TaskID    uuid.UUID
	Created   bool // true=新建了任务+outbox; false=因去重被跳过
	Duplicate bool
}

// Service 负责把 URL 双写入库(tasks + outbox)。
type Service struct {
	pool *pgxpool.Pool
	q    *repo.Queries
}

// New 构造 ingest 服务。直接复用连接池, repo.Queries 包一层 DBTX。
func New(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool, q: repo.New(pool)}
}

// hashURL 计算 URL 的 sha256 十六进制, 作为去重键与 Kafka 消息 key。
func hashURL(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// deriveSource 按域名粗分内容来源, 与 Python 端 generate_obsidian_note 的来源标注保持一致即可。
func deriveSource(raw string) string {
	lower := strings.ToLower(raw)
	switch {
	case strings.Contains(lower, "mp.weixin.qq.com"), strings.Contains(lower, "weixin.qq.com"):
		return "wechat"
	case strings.Contains(lower, "twitter.com"), strings.Contains(lower, "x.com"):
		return "x"
	case strings.Contains(lower, "zhihu.com"):
		return "zhihu"
	default:
		return "web"
	}
}

// Submit 校验 URL, 计算 url_hash, 在同一事务内写入 tasks + outbox。
//
// 去重语义: 若 url_hash 已存在(唯一索引冲突, pgcode 23505), 视为重复 URL —— 回滚事务且不写 outbox,
// 因此不会向 Kafka 重复投递。返回 Duplicate=true, 调用方据此跳过即可。
//
// 返回 Created=true 表示本次新建了任务 + outbox 行。
func (s *Service) Submit(ctx context.Context, rawURL string, meta Meta) (Result, error) {
	// 1) 参数校验
	norm, err := validate.ValidateURL(rawURL)
	if err != nil {
		return Result{}, fmt.Errorf("validate url: %w", err)
	}
	meta.URL = norm
	if meta.Source == "" {
		meta.Source = deriveSource(norm)
	}

	hash := hashURL(norm)

	// 2) 同事务双写 tasks + outbox
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx) // 提交成功后 Rollback 是 no-op

	qtx := s.q.WithTx(tx)

	payload, err := json.Marshal(meta)
	if err != nil {
		return Result{}, fmt.Errorf("marshal payload: %w", err)
	}

	task, err := qtx.InsertTask(ctx, repo.InsertTaskParams{
		Url:     norm,
		UrlHash: hash,
		Source:  &meta.Source,
		Status:  repo.TaskStatusPending,
		Payload: payload,
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			// 唯一索引冲突 => 重复 URL, 回滚, 不写 outbox(故不会重复投递 Kafka)
			slog.Debug("duplicate url, skip", "url", norm, "hash", hash)
			return Result{Duplicate: true}, nil
		}
		return Result{}, fmt.Errorf("insert task: %w", err)
	}

	if _, err := qtx.InsertOutbox(ctx, repo.InsertOutboxParams{
		Topic:   kafka.TopicArticleTasks,
		Key:     hash,
		Payload: payload,
		Status:  repo.OutboxStatusPending,
	}); err != nil {
		return Result{}, fmt.Errorf("insert outbox: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return Result{}, fmt.Errorf("commit tx: %w", err)
	}

	slog.Info("task enqueued (outbox pending)", "url", norm, "task_id", task.ID, "source", meta.Source)
	return Result{TaskID: task.ID, Created: true}, nil
}
