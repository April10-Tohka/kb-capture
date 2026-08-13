// Package dedup — 带冷却窗口的 URL 去重判定(见设计文档 §2.3)。
//
// 判定逻辑用 UPSERT + 时间比较一次性完成"是否入队"+"更新去重表":
//
//	INSERT INTO gateway.url_seen ... VALUES ($1, now(), now(), 1)
//	ON CONFLICT (url) DO UPDATE
//	SET last_enqueued_at = now(), seen_count = seen_count + 1
//	WHERE last_enqueued_at < now() - ($2 * interval '1 second')
//	RETURNING url;
//
// RETURNING 命中(影响 1 行) => 应入队; 冷却期内 WHERE 挡住(影响 0 行) => 跳过。
// 本函数不自行开事务, 由调用方(outbox.Service)在持有 tx 时调用, 保证"判重+写outbox"原子性。
package dedup

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Repository 提供 URL 去重判定。
type Repository struct{}

// NewRepository 构造 Repository(无状态, 仅封装 SQL)。
func NewRepository() *Repository { return &Repository{} }

// ShouldEnqueue 在给定事务内执行冷却窗口去重判定。
// 返回 true 表示该 URL 应入队(新 URL 或冷却期已过); false 表示冷却期内, 跳过。
func (r *Repository) ShouldEnqueue(ctx context.Context, tx pgx.Tx, normalizedURL string, cooldownSec int) (bool, error) {
	const sql = `
INSERT INTO gateway.url_seen (url, first_seen_at, last_enqueued_at, seen_count)
VALUES ($1, now(), now(), 1)
ON CONFLICT (url) DO UPDATE
SET last_enqueued_at = now(),
    seen_count = gateway.url_seen.seen_count + 1
WHERE gateway.url_seen.last_enqueued_at < now() - ($2 * interval '1 second')`
	tag, err := tx.Exec(ctx, sql, normalizedURL, cooldownSec)
	if err != nil {
		return false, err
	}
	// INSERT 0 1 => 新插入或冷却期过更新(应入队); INSERT 0 0 => 冷却期内未更新(跳过)。
	return tag.RowsAffected() == 1, nil
}
