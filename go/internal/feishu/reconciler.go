package feishu

import (
	"context"
	"log/slog"
	"time"
)

const (
	ragReconcileInterval = 30 * time.Second
	ragTimeoutThreshold  = 5 * time.Minute
)

// RunReconciler 后台周期扫描, 兜底两类异常:
//   (a) message_id 为空且 pending → 补发"思考中"并回填(SendThinking 崩溃场景)
//   (d) pending 且创建超阈值    → patch 超时提示(检索耗时较长)
//
// 由 main 在独立 goroutine 启动; ctx 取消时退出。
func (c *Client) RunReconciler(ctx context.Context) {
	ticker := time.NewTicker(ragReconcileInterval)
	defer ticker.Stop()
	slog.Info("[RAG] reconciler started", "interval", ragReconcileInterval)
	for {
		select {
		case <-ctx.Done():
			slog.Info("[RAG] reconciler stopped")
			return
		case <-ticker.C:
			c.reconcile(ctx)
		}
	}
}

func (c *Client) reconcile(ctx context.Context) {
	// (a) 补发 message_id 为空的 pending
	nulls, err := c.listRAGNullMessage(ctx)
	if err != nil {
		slog.Error("[RAG] reconcile list null message failed", "err", err)
	} else {
		for _, q := range nulls {
			mid, serr := c.SendThinking(ctx, q.ChatID, q.ID.String())
			if serr != nil {
				slog.Error("[RAG] reconcile send thinking failed", "id", q.ID, "err", serr)
				continue
			}
			if berr := c.setRAGMessageID(ctx, q.ID, mid); berr != nil {
				slog.Error("[RAG] reconcile backfill failed", "id", q.ID, "err", berr)
			}
		}
	}

	// (d) 超时 pending → patch 超时提示(成功则翻 done, 避免每轮重复刷屏)
	since := time.Now().Add(-ragTimeoutThreshold)
	timeout, err := c.listRAGTimeout(ctx, since)
	if err != nil {
		slog.Error("[RAG] reconcile list timeout failed", "err", err)
		return
	}
	for _, q := range timeout {
		if q.MessageID == "" {
			continue // 等下一轮补发"思考中"
		}
		if perr := c.patchWithRetry(ctx, q.MessageID, "检索耗时较长，请稍候或换问法"); perr != nil {
			slog.Error("[RAG] reconcile patch timeout failed", "id", q.ID, "err", perr)
			continue
		}
		if _, uerr := c.pool.Exec(ctx,
			`UPDATE rag_questions SET rag_status='done', updated_at=now() WHERE id=$1 AND rag_status='pending'`, q.ID); uerr != nil {
			slog.Error("[RAG] reconcile mark timeout done failed", "id", q.ID, "err", uerr)
		}
	}
}
