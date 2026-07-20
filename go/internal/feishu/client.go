// Package feishu — 飞书 WS 长连接收事件 + URL 抽取。
// Go 职责(基础设施): 仅收事件 + 抽取 URL, 不写 Wiki/Obsidian(那是 Python 的活)。
package feishu

import (
	"context"
	"encoding/json"
	"log/slog"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

// Message 是经飞书事件解析、URL 抽取后的归一化结构, 供下游(Phase 3 校验/去重/Outbox)消费。
type Message struct {
	MessageID   string
	ChatID      string
	ChatType    string // "group" | "p2p"
	MessageType string // "text" | "image" | "file" | ...
	URLs        []string
	Text        string // 解析后的纯文本(命令路由用); 非 text 消息为空
	RawContent  string
}

// URLHandler 处理一条已抽取 URL 的飞书消息。
// Phase 2 仅打印; Phase 3 起改为 校验+去重+写 Outbox(Transactional Outbox); relay 推 Kafka 在 Phase 4。
type URLHandler func(ctx context.Context, msg Message) error

// Client 封装飞书 WS 长连接。
type Client struct {
	appID     string
	appSecret string
	handler   URLHandler
	domain    string
	logLevel  larkcore.LogLevel
}

// Option 调整 Client 的可选行为(函数式选项, 不破坏 NewClient 既有签名)。
type Option func(*Client)

// WithDomain 设置飞书开放平台域名。
// 默认 lark.LarkBaseUrl(国际版 Lark https://open.larksuite.com), 本项目即国际版 Lark。
// 若改用中国飞书, 传 WithDomain(lark.FeishuBaseUrl)(https://open.feishu.cn)。
// ⚠️ 注意: 官方示例代码里写的是 lark.LarkBaseUrl, 本项目用的就是国际版, 故默认保持一致;
//    若误用中国飞书端点, 需显式传 WithDomain(lark.FeishuBaseUrl)。
func WithDomain(domain string) Option {
	return func(c *Client) { c.domain = domain }
}

// WithLogLevel 设置 SDK 内部日志级别。默认 LogLevelInfo(生产够用);
// 排查 WS 握手/重连问题时可临时传 larkcore.LogLevelDebug。
func WithLogLevel(level larkcore.LogLevel) Option {
	return func(c *Client) { c.logLevel = level }
}

// NewClient 构造飞书客户端。handler 为消息处理回调(Phase 2 打印, Phase 3 入队)。
// 可选 Option: WithDomain / WithLogLevel。
func NewClient(appID, appSecret string, handler URLHandler, opts ...Option) *Client {
	c := &Client{
		appID:     appID,
		appSecret: appSecret,
		handler:   handler,
		domain:    lark.LarkBaseUrl, // 国际版 Lark (open.larksuite.com); 中国飞书传 WithDomain(lark.FeishuBaseUrl)
		logLevel:  larkcore.LogLevelInfo,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Start 建立 WS 长连接并阻塞, 直到 ctx 取消或连接异常。
// 与官方示例用 context.Background() 不同, 这里传入可取消的 ctx, 配合 main 的信号监听实现优雅退出。
func (c *Client) Start(ctx context.Context) error {
	// NewEventDispatcher 的两个空串分别是 eventVerificationToken 与 eventEncryptKey。
	// WS 长连接已通过 app_id/app_secret 握手鉴权, 通常无需事件级校验; 若开启事件订阅加密再补 encryptKey。
	// 本项目只消费 IM 消息事件, 不订阅审批等自定义事件, 故不注册 OnCustomizedEvent。
	eventDispatcher := dispatcher.NewEventDispatcher("", "").
		OnP2MessageReceiveV1(c.onMessageReceive)

	wsClient := larkws.NewClient(c.appID, c.appSecret,
		larkws.WithDomain(c.domain),
		larkws.WithEventHandler(eventDispatcher),
		larkws.WithLogLevel(c.logLevel),
	)
	slog.Info("feishu ws connecting", "app_id", c.appID, "domain", c.domain)
	return wsClient.Start(ctx)
}

// onMessageReceive 是 P2 消息接收事件的回调: 解析文本消息 -> 抽取 URL -> 交给 handler。
func (c *Client) onMessageReceive(ctx context.Context, event *larkim.P2MessageReceiveV1) error {
	if event == nil || event.Event == nil || event.Event.Message == nil {
		return nil
	}
	msg := event.Event.Message

	chatType, messageType, chatID, messageID, content := "", "", "", "", ""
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

	slog.Debug("feishu message received", "message_id", messageID, "chat_type", chatType, "type", messageType)

	// Phase 2 仅处理文本消息; 后续可扩展 post/image 等富文本里的 URL 抽取
	if messageType != "text" {
		slog.Debug("skip non-text feishu message", "type", messageType, "chat_id", chatID)
		return nil
	}

	// 文本消息的 content 是 JSON: {"text":"..."}; 解析失败时回退为原文
	text := content
	var tc struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal([]byte(content), &tc); err == nil {
		text = tc.Text
	}

	// 群内 @机器人 即视为 RAG 提问入口（本期仅占位，处理逻辑后续实现）
	if isBotMentioned(msg) {
		slog.Info("[TODO] @bot RAG query received (处理逻辑待实现)",
			"message_id", messageID, "chat_id", chatID, "text", text)
		return nil
	}

	urls := ExtractURLs(text)
	m := Message{
		MessageID:   messageID,
		ChatID:      chatID,
		ChatType:    chatType,
		MessageType: messageType,
		URLs:        urls,
		Text:        text,
		RawContent:  content,
	}
	return c.handler(ctx, m)
}

// isBotMentioned 判定消息是否 @了本机器人（飞书群 @机器人 = RAG 提问入口）。
// 注意：回调里的是 *larkim.EventMessage（不是 *larkim.Message），二者类型不同；
// EventMessage.Mentions []*MentionEvent，MentionEvent.MentionedType *string（"bot" 表示 @机器人）。
func isBotMentioned(msg *larkim.EventMessage) bool {
	if msg == nil || len(msg.Mentions) == 0 {
		return false
	}
	for _, m := range msg.Mentions {
		if m != nil && m.MentionedType != nil && *m.MentionedType == "bot" {
			return true
		}
	}
	return false
}
