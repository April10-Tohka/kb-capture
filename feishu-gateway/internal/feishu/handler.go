// Package feishu — 飞书 WS 长连接收群消息 + URL 抽取归一化(见设计文档 §2.2 / §M6)。
//
// 职责边界(设计文档 §2.2): 事件处理只做 反序列化 → urlx.Extract → Normalize → 注入的 EnqueueFunc,
// 本身不做任何数据库 / Kafka 操作, 便于单元测试(mock 掉 EnqueueFunc)。
// 第一期只处理 text 消息; 其余类型记录日志但不报错(避免回调 panic 影响长连接)。
package feishu

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"feishu-gateway/internal/urlx"
)

// IncomingMessage 是飞书事件解析后的归一化结构。
type IncomingMessage struct {
	MessageID    string
	ChatID       string
	ChatType     string // "group" | "p2p" | "topic_group"
	MessageType  string // "text" | "image" | ...
	Text         string
	SenderOpenID string
}

// Source 是飞书侧溯源信息; main 负责映射到 outbox.Source(保持 feishu 包与 outbox 解耦)。
type Source struct {
	Channel      string // 固定 "feishu"
	ChatID       string
	MessageID    string
	SenderOpenID string
}

// EnqueueFunc 由 main 注入: 把归一化 URL + 溯源交给 outbox 服务。feishu 包不直接依赖 outbox/dedup/kafka。
type EnqueueFunc func(ctx context.Context, normalizedURL string, src Source) error

// AskFunc 由 main 注入: @机器人提问时, 发占位消息 + produce rag.query.request。
// feishu 包不直接依赖 bot/kafka, 便于解耦与单测。
type AskFunc func(ctx context.Context, chatID, question string) error

// handleMessage 是 im.message.receive_v1 (P2) 事件回调。
func (c *Client) handleMessage(ctx context.Context, event *larkim.P2MessageReceiveV1) error {
	if event == nil || event.Event == nil || event.Event.Message == nil {
		return nil
	}
	msg := event.Event.Message

	var chatType, messageType, chatID, messageID, content string
	if msg.ChatType != nil {
		chatType = *msg.ChatType
	}
	if msg.MessageType != nil {
		messageType = *msg.MessageType
	}
	if msg.ChatId != nil {
		chatID = *msg.ChatId
	}
	if msg.MessageId != nil {
		messageID = *msg.MessageId
	}
	if msg.Content != nil {
		content = *msg.Content
	}

	senderOpenID := ""
	if event.Event.Sender != nil && event.Event.Sender.SenderId != nil && event.Event.Sender.SenderId.OpenId != nil {
		senderOpenID = *event.Event.Sender.SenderId.OpenId
	}

	slog.Debug("feishu message received", "message_id", messageID, "chat_type", chatType, "type", messageType)

	// 第一期只处理 text; 其余类型仅记录日志, 不报错(设计文档 §2.2)。
	if messageType != "text" {
		slog.Info("skip non-text feishu message", "type", messageType, "chat_id", chatID, "message_id", messageID)
		return nil
	}

	// text 消息 content 是 JSON {"text":"..."}; 解析失败回退为原文。
	text := content
	var tc struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal([]byte(content), &tc); err == nil {
		text = tc.Text
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}

	// @机器人问答分支: 若消息 @了本机器人(且配置了 botOpenID), 走问答链路, 不做 URL 入队。
	if c.botOpenID != "" && c.askFunc != nil {
		if question, ok := extractMentionQuestion(text, msg, c.botOpenID); ok {
			slog.Info("bot mentioned, dispatch to ask", "chat_id", chatID, "message_id", messageID)
			if err := c.askFunc(ctx, chatID, question); err != nil {
				slog.Error("ask failed", "err", err, "chat_id", chatID, "message_id", messageID)
			}
			return nil
		}
	}

	urls := urlx.Extract(text)
	if len(urls) == 0 {
		slog.Info("feishu message without url", "chat_id", chatID, "message_id", messageID)
		return nil
	}

	src := Source{Channel: "feishu", ChatID: chatID, MessageID: messageID, SenderOpenID: senderOpenID}
	for _, raw := range urls {
		norm, err := urlx.Normalize(raw)
		if err != nil {
			slog.Warn("url normalize failed, skip", "raw", raw, "err", err, "message_id", messageID)
			continue
		}
		if err := c.enqueue(ctx, norm, src); err != nil {
			slog.Error("enqueue url failed", "url", norm, "err", err, "message_id", messageID)
			continue
		}
		slog.Info("url accepted from feishu", "url", norm, "raw", raw, "message_id", messageID, "chat_id", chatID)
	}
	return nil
}

// extractMentionQuestion 检查消息是否 @了本机器人(botOpenID), 若是则去掉所有 @占位符返回问题文本。
//
// 飞书 text 消息里 @实体显示为 mention.key(如 "@_user_1"); 去掉后剩余即为用户问题。
// 未 @本机器人 或 去掉后为空 → 返回 ("", false)。
func extractMentionQuestion(text string, msg *larkim.EventMessage, botOpenID string) (string, bool) {
	if msg.Mentions == nil {
		return "", false
	}
	mentioned := false
	for _, m := range msg.Mentions {
		if m == nil {
			continue
		}
		if m.Id != nil && m.Id.OpenId != nil && *m.Id.OpenId == botOpenID {
			mentioned = true
		}
		if m.Key != nil {
			text = strings.ReplaceAll(text, *m.Key, "")
		}
	}
	if !mentioned {
		return "", false
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return "", false
	}
	return text, true
}
