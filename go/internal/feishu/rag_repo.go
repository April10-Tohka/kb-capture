package feishu

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// ragQuestion 是 rag_questions 表的一行(仅含本服务用到的字段)。
type ragQuestion struct {
	ID        uuid.UUID
	MessageID string
	ChatID    string
	Question  string
	Answer    string
	Status    string
	Attempts  int
	CreatedAt time.Time
}

// getRAGQuestion 按 id 查一条提问记录(取 message_id 用于 patch)。
func (c *Client) getRAGQuestion(ctx context.Context, id uuid.UUID) (*ragQuestion, error) {
	row := c.pool.QueryRow(ctx,
		`SELECT id, message_id, chat_id, question, answer, rag_status, attempts, created_at
		 FROM rag_questions WHERE id=$1`, id)
	var q ragQuestion
	if err := row.Scan(&q.ID, &q.MessageID, &q.ChatID, &q.Question, &q.Answer, &q.Status, &q.Attempts, &q.CreatedAt); err != nil {
		return nil, err
	}
	return &q, nil
}

// setRAGMessageID 回填飞书 message_id(SendThinking 成功后)。
func (c *Client) setRAGMessageID(ctx context.Context, id uuid.UUID, messageID string) error {
	_, err := c.pool.Exec(ctx,
		`UPDATE rag_questions SET message_id=$1, updated_at=now() WHERE id=$2`, messageID, id)
	return err
}

// finishRAG 写回答案并翻状态(done/failed)。
func (c *Client) finishRAG(ctx context.Context, id uuid.UUID, answer, status string) error {
	_, err := c.pool.Exec(ctx,
		`UPDATE rag_questions SET answer=$1, rag_status=$2, updated_at=now() WHERE id=$3`,
		answer, status, id)
	return err
}

// listRAGNullMessage 扫 message_id 为空且仍 pending 的提问(reconciler 补发"思考中")。
func (c *Client) listRAGNullMessage(ctx context.Context) ([]ragQuestion, error) {
	rows, err := c.pool.Query(ctx,
		`SELECT id, message_id, chat_id, question
		 FROM rag_questions WHERE message_id='' AND rag_status='pending'
		 ORDER BY created_at ASC LIMIT 50`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ragQuestion
	for rows.Next() {
		var q ragQuestion
		if err := rows.Scan(&q.ID, &q.MessageID, &q.ChatID, &q.Question); err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

// listRAGTimeout 扫创建超过阈值且仍 pending 的提问(reconciler patch 超时提示)。
func (c *Client) listRAGTimeout(ctx context.Context, since time.Time) ([]ragQuestion, error) {
	rows, err := c.pool.Query(ctx,
		`SELECT id, message_id, chat_id, question
		 FROM rag_questions WHERE rag_status='pending' AND created_at < $1
		 ORDER BY created_at ASC LIMIT 50`, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ragQuestion
	for rows.Next() {
		var q ragQuestion
		if err := rows.Scan(&q.ID, &q.MessageID, &q.ChatID, &q.Question); err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, rows.Err()
}
