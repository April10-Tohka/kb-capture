package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"

	kafkaclient "kb-capture/internal/kafka"
)

// ragResultPayload 是 Python worker_rag 发回的结果结构。
type ragResultPayload struct {
	RAGQuestionID string        `json:"rag_question_id"`
	Answer        string        `json:"answer"`
	Citations      []ragCitation `json:"citations"`
	Status        string        `json:"status"` // "ok" | "failed"
}

// ragCitation 与 Python rag/retrieve.ask 返回的 citations 字段对齐(title / source_url)。
type ragCitation struct {
	Title     string `json:"title"`
	SourceURL string `json:"source_url"`
}

// RunResultConsumer 消费 feishu.rag.results, 按 rag_question_id 查 message_id 并 patch 飞书消息。
// 由 main 在独立 goroutine 启动; ctx 取消时退出。
func (c *Client) RunResultConsumer(ctx context.Context) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     c.brokers,
		Topic:       kafkaclient.TopicFeishuRagResults,
		GroupID:     "go-rag-result",
		StartOffset: kafka.FirstOffset,
	})
	defer r.Close()
	slog.Info("[RAG] result consumer started", "topic", kafkaclient.TopicFeishuRagResults)
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				slog.Info("[RAG] result consumer stopped")
				return
			}
			slog.Error("[RAG] result read failed", "err", err)
			continue
		}
		c.handleRAGResult(ctx, m)
		if cerr := r.CommitMessages(ctx, m); cerr != nil {
			slog.Error("[RAG] result commit failed", "err", cerr)
		}
	}
}

func (c *Client) handleRAGResult(ctx context.Context, m kafka.Message) {
	var p ragResultPayload
	if err := json.Unmarshal(m.Value, &p); err != nil {
		slog.Error("[RAG] result unmarshal failed (skip)", "err", err)
		return
	}
	qid, err := uuid.Parse(p.RAGQuestionID)
	if err != nil {
		slog.Error("[RAG] result bad id (skip)", "id", p.RAGQuestionID)
		return
	}
	q, err := c.getRAGQuestion(ctx, qid)
	if err != nil {
		slog.Error("[RAG] result lookup failed", "id", p.RAGQuestionID, "err", err)
		return
	}

	// 结果先到但"思考中"还没发出(SendThinking 崩溃): 兜底补发, 否则答案无处可贴。
	if q.MessageID == "" {
		mid, serr := c.SendThinking(ctx, q.ChatID, p.RAGQuestionID)
		if serr != nil {
			slog.Error("[RAG] result fallback send thinking failed", "id", p.RAGQuestionID, "err", serr)
			return
		}
		if berr := c.setRAGMessageID(ctx, qid, mid); berr != nil {
			slog.Error("[RAG] result fallback backfill failed", "id", p.RAGQuestionID, "err", berr)
		}
		q.MessageID = mid
	}

	var text string
	if p.Status == "failed" {
		text = "抱歉，知识库检索暂时失败，请稍后再试。"
	} else {
		text = renderRAGAnswer(p.Answer, p.Citations)
	}

	// patch 失败: 3 次指数退避; 仍失败记日志, 但答案已落 DB, 仍置 done 不阻塞。
	if err := c.patchWithRetry(ctx, q.MessageID, text); err != nil {
		slog.Error("[RAG] patch failed after retries (answer stored in DB)", "id", p.RAGQuestionID, "err", err)
	}
	status := "done"
	if p.Status == "failed" {
		status = "failed"
	}
	if ferr := c.finishRAG(ctx, qid, p.Answer, status); ferr != nil {
		slog.Error("[RAG] finish update failed", "id", p.RAGQuestionID, "err", ferr)
	}
}

// patchWithRetry 对 PatchText 做最多 3 次指数退避重试。
func (c *Client) patchWithRetry(ctx context.Context, messageID, text string) error {
	var lastErr error
	for i := 0; i < 3; i++ {
		if err := c.PatchText(ctx, messageID, text); err != nil {
			lastErr = err
			backoff := time.Duration(1<<uint(i)) * 200 * time.Millisecond
			slog.Warn("[RAG] patch retry", "attempt", i+1, "backoff", backoff, "err", err)
			select {
			case <-ctx.Done():
				return lastErr
			case <-time.After(backoff):
			}
			continue
		}
		return nil
	}
	return lastErr
}

// renderRAGAnswer 组装最终文本消息(答案 + 引用), 遵循渲染规则(截断 2000 / 引用前 5 / 空结果兜底)。
func renderRAGAnswer(answer string, citations []ragCitation) string {
	const maxAnswer = 2000
	if answer == "" {
		return "未能在知识库中找到相关答案，换个问法试试？"
	}
	text := answer
	if runes := []rune(answer); len(runes) > maxAnswer {
		text = string(runes[:maxAnswer]) + "…（内容已截断，完整版见知识库）"
	}
	if len(citations) == 0 {
		return text
	}
	text += "\n\n参考来源："
	n := len(citations)
	if n > 5 {
		n = 5
	}
	for i := 0; i < n; i++ {
		c := citations[i]
		title := c.Title
		if title == "" {
			title = "（无标题）"
		}
		text += fmt.Sprintf("\n[%d] 《%s》 %s", i+1, title, c.SourceURL)
	}
	return text
}
