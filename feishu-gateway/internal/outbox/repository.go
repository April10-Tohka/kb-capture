package outbox

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Repository 封装 gateway.outbox_events 的读写。
type Repository struct{}

// NewRepository 构造 Repository。
func NewRepository() *Repository { return &Repository{} }

// Insert 在给定事务内写入一条 pending outbox 行, 返回自增 id。
func (r *Repository) Insert(ctx context.Context, tx pgx.Tx, topic, messageKey string, payloadBytes []byte) (int64, error) {
	const sql = `
INSERT INTO gateway.outbox_events (topic, message_key, payload, status)
VALUES ($1, $2, $3, 'pending')
RETURNING id`
	var id int64
	if err := tx.QueryRow(ctx, sql, topic, messageKey, payloadBytes).Scan(&id); err != nil {
		return 0, fmt.Errorf("outbox: insert: %w", err)
	}
	return id, nil
}

// FetchPending 在给定事务内取一批 pending 行(ORDER BY id, FOR UPDATE SKIP LOCKED)。
// SKIP LOCKED 为未来多实例部署预留; 单实例下不影响正确性。
func (r *Repository) FetchPending(ctx context.Context, tx pgx.Tx, limit int) ([]Event, error) {
	const sql = `
SELECT id, topic, message_key, payload, retry_count
FROM gateway.outbox_events
WHERE status = 'pending'
ORDER BY id
LIMIT $1
FOR UPDATE SKIP LOCKED`
	rows, err := tx.Query(ctx, sql, limit)
	if err != nil {
		return nil, fmt.Errorf("outbox: fetch pending: %w", err)
	}
	defer rows.Close()

	var events []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.Topic, &e.MessageKey, &e.Payload, &e.RetryCount); err != nil {
			return nil, fmt.Errorf("outbox: scan: %w", err)
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: rows: %w", err)
	}
	return events, nil
}

// MarkSent 标记一行投递成功。
func (r *Repository) MarkSent(ctx context.Context, tx pgx.Tx, id int64) error {
	const sql = `UPDATE gateway.outbox_events SET status='sent', sent_at=now() WHERE id=$1`
	_, err := tx.Exec(ctx, sql, id)
	if err != nil {
		return fmt.Errorf("outbox: mark sent: %w", err)
	}
	return nil
}

// MarkFailed 累加 retry_count 并记录 last_error; status 保持 pending, 等下一轮重试
// (设计文档 §2.5: 超阈值不丢弃、不放弃)。
func (r *Repository) MarkFailed(ctx context.Context, tx pgx.Tx, id int64, lastError string) error {
	const sql = `UPDATE gateway.outbox_events SET retry_count = retry_count + 1, last_error = $2 WHERE id=$1`
	_, err := tx.Exec(ctx, sql, id, lastError)
	if err != nil {
		return fmt.Errorf("outbox: mark failed: %w", err)
	}
	return nil
}
