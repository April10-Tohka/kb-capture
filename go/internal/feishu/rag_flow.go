package feishu

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/google/uuid"

	kafkaclient "kb-capture/internal/kafka"
)

// StartRAG 编排 @机器人 提问（方案 A + A2）:
//  1. 同事务写 rag_questions(pending, message_id='') + outbox(feishu.rag, key=rag_question_id)。
//  2. relay 后台 goroutine 扫 pending 投递 Kafka(至少一次)。
//  3. 发"思考中"拿到 message_id 并回填; 若此步崩溃, reconciler 补发并回填。
//
// 异步调用(不阻塞飞书 WS 事件回调)。
func (c *Client) StartRAG(ctx context.Context, chatID, question string) {
	qid := uuid.New()
	payload, err := json.Marshal(map[string]string{
		"rag_question_id": qid.String(),
		"question":        question,
		"chat_id":         chatID,
	})
	if err != nil {
		slog.Error("[RAG] marshal payload failed", "err", err)
		return
	}

	tx, err := c.pool.Begin(ctx)
	if err != nil {
		slog.Error("[RAG] begin tx failed", "err", err)
		return
	}
	defer tx.Rollback(ctx) // 提交成功后 Rollback 是 no-op

	if _, err := tx.Exec(ctx,
		`INSERT INTO rag_questions (id, message_id, chat_id, question, rag_status, attempts)
		 VALUES ($1, '', $2, $3, 'pending', 0)`,
		qid, chatID, question); err != nil {
		slog.Error("[RAG] insert rag_questions failed", "rag_question_id", qid.String(), "err", err)
		return
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (topic, key, payload, status) VALUES ($1, $2, $3, 'pending')`,
		kafkaclient.TopicFeishuRag, qid.String(), payload); err != nil {
		slog.Error("[RAG] insert outbox failed", "rag_question_id", qid.String(), "err", err)
		return
	}
	if err := tx.Commit(ctx); err != nil {
		slog.Error("[RAG] commit tx failed", "rag_question_id", qid.String(), "err", err)
		return
	}
	slog.Info("[RAG] enqueued", "rag_question_id", qid.String(), "chat_id", chatID)

	// 发"思考中"并回填 message_id(崩溃则由 reconciler 补发)。
	msgID, err := c.SendThinking(ctx, chatID, qid.String())
	if err != nil {
		slog.Error("[RAG] send thinking failed (reconciler will retry)", "rag_question_id", qid.String(), "err", err)
		return
	}
	if _, err := c.pool.Exec(ctx,
		`UPDATE rag_questions SET message_id=$1, updated_at=now() WHERE id=$2`, msgID, qid); err != nil {
		slog.Error("[RAG] backfill message_id failed", "rag_question_id", qid.String(), "err", err)
	}
}
