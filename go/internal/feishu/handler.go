// Package feishu — 消息事件处理。
//
// 收到群消息 → 从 content JSON 解析文本 → urlx 提取 URL → outbox.Service.EnqueueURL
// (归一化 → 判重 → 建 articles 行 → 写 outbox), 之后由 relay 投递到 Kafka。
package feishu

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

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

// HandleMessage 处理 im.message.receive_v1 事件(v2 协议, schema 2.0)。
// 消息文本从 content JSON 解析; 无 URL 则跳过(返回 nil, 不重投)。
func (h *Handler) HandleMessage(ctx context.Context, event *larkim.P2MessageReceiveV1) error {
	d := event.Event
	if d == nil || d.Message == nil {
		return nil
	}
	text := messageText(d.Message)
	rawURL, ok := urlx.Extract(text)
	if !ok {
		slog.Info("feishu: message has no url, skip",
			"chat_id", strPtr(d.Message.ChatId), "msg_id", strPtr(d.Message.MessageId))
		return nil
	}

	openID := senderOpenID(d)
	res, err := h.outbox.EnqueueURL(ctx, rawURL, openID, outbox.Source{
		Channel:      "feishu",
		ChatID:       strPtr(d.Message.ChatId),
		MessageID:    strPtr(d.Message.MessageId),
		SenderOpenID: openID,
	})
	if err != nil {
		slog.Error("feishu: enqueue failed", "url", rawURL, "err", err)
		return err // 返回错误交由 SDK 重试/重投
	}
	if res.Enqueued {
		slog.Info("feishu: url enqueued",
			"url", res.URL, "article_id", res.ArticleID, "chat_id", strPtr(d.Message.ChatId))
	} else {
		slog.Info("feishu: url dedup skipped", "url", res.URL, "chat_id", strPtr(d.Message.ChatId))
	}
	return nil
}

// messageText 从 v2 消息 content(JSON 字符串)中提取纯文本。
// 支持 text({"text": ...}) 与 post(富文本, 拼接 text 标签) 两种常见类型。
func messageText(m *larkim.EventMessage) string {
	if m.Content == nil {
		return ""
	}
	var raw struct {
		Text    string `json:"text"`
		Content [][]struct {
			Tag  string `json:"tag"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal([]byte(*m.Content), &raw); err != nil {
		return ""
	}
	if raw.Text != "" {
		return raw.Text
	}
	var b strings.Builder
	for _, para := range raw.Content {
		for _, el := range para {
			b.WriteString(el.Text)
		}
	}
	return b.String()
}

// senderOpenID 返回消息发送者的 open_id(可能为空)。
func senderOpenID(d *larkim.P2MessageReceiveV1Data) string {
	if d.Sender != nil && d.Sender.SenderId != nil && d.Sender.SenderId.OpenId != nil {
		return *d.Sender.SenderId.OpenId
	}
	return ""
}

// strPtr 解引用 *string, 为空返回 ""。
func strPtr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
