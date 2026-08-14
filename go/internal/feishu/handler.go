// Package feishu — 消息事件处理。
//
// 收到群消息 → urlx 提取 URL → outbox.Service.EnqueueURL(归一化 → 判重 →
// 建 articles 行 → 写 outbox), 之后由 relay 投递到 Kafka。
package feishu

import (
	"context"
	"log/slog"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"kb-capture/gateway/internal/outbox"
	"kb-capture/gateway/internal/urlx"
)

// Handler 处理飞书消息事件, 依赖 outbox 服务完成入队。
type Handler struct {
	outbox *outbox.Service
}

// NewHandler 构造消息处理器。
func NewHandler(outboxSvc *outbox.Service) *Handler {
	return &Handler{outbox: outboxSvc}
}

// HandleMessage 处理 im.v1.message_receive_v1 事件。
// 消息文本优先取过滤掉 @机器人 的 TextWithoutAtBot; 无 URL 则跳过(返回 nil, 不重投)。
func (h *Handler) HandleMessage(ctx context.Context, event *larkim.P1MessageReceiveV1) error {
	d := event.Event
	if d == nil {
		return nil
	}

	text := d.TextWithoutAtBot
	if text == "" {
		text = d.Text
	}

	rawURL, ok := urlx.Extract(text)
	if !ok {
		slog.Info("feishu: message has no url, skip",
			"chat_id", d.OpenChatID, "msg_id", d.OpenMessageID)
		return nil
	}

	res, err := h.outbox.EnqueueURL(ctx, rawURL, d.OpenID, outbox.Source{
		Channel:      "feishu",
		ChatID:       d.OpenChatID,
		MessageID:    d.OpenMessageID,
		SenderOpenID: d.OpenID,
	})
	if err != nil {
		slog.Error("feishu: enqueue failed", "url", rawURL, "err", err)
		return err // 返回错误交由 SDK 重试/重投
	}
	if res.Enqueued {
		slog.Info("feishu: url enqueued",
			"url", res.URL, "article_id", res.ArticleID, "chat_id", d.OpenChatID)
	} else {
		slog.Info("feishu: url dedup skipped", "url", res.URL, "chat_id", d.OpenChatID)
	}
	return nil
}
