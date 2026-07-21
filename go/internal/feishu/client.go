// Package feishu — 飞书 WS 长连接收事件 + URL 抽取 + @机器人 RAG 问答编排。
// Go 职责(基础设施): 收事件 + 抽取 URL + 管飞书收发(发"思考中"/patch 结果); 不写 Wiki/Obsidian。
package feishu

import (
	"context"
	"encoding/json"
	"log/slog"
	"regexp"
	"strings"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Message 是经飞书事件解析、URL 抽取后的归一化结构, 供下游(校验/去重/Outbox)消费。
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
type URLHandler func(ctx context.Context, msg Message) error

// Client 封装飞书 WS 长连接 + 收发消息 + RAG 编排所需依赖(池 / lark REST 客户端 / Kafka brokers)。
type Client struct {
	appID      string
	appSecret  string
	handler    URLHandler
	domain     string
	logLevel   larkcore.LogLevel
	larkClient *lark.Client  // 飞书 REST 客户端(发/编辑消息用)
	pool       *pgxpool.Pool // PostgreSQL(rag_questions + outbox 双写)
	brokers    []string      // Kafka brokers(RAG 结果消费者连接用)
}

// Option 调整 Client 的可选行为(函数式选项, 不破坏 NewClient 既有签名)。
type Option func(*Client)

// WithDomain 设置飞书开放平台域名(默认国际版 Lark; 中国飞书传 lark.FeishuBaseUrl)。
func WithDomain(domain string) Option {
	return func(c *Client) { c.domain = domain }
}

// WithLogLevel 设置 SDK 内部日志级别。
func WithLogLevel(level larkcore.LogLevel) Option {
	return func(c *Client) { c.logLevel = level }
}

// WithDB 注入 PostgreSQL 连接池(RAG 编排双写 rag_questions + outbox 用)。
func WithDB(pool *pgxpool.Pool) Option {
	return func(c *Client) { c.pool = pool }
}

// WithKafkaBrokers 注入 Kafka brokers(RAG 结果消费者连接 feishu.rag.results 用)。
func WithKafkaBrokers(brokers []string) Option {
	return func(c *Client) { c.brokers = brokers }
}

// NewClient 构造飞书客户端。handler 为消息处理回调。
func NewClient(appID, appSecret string, handler URLHandler, opts ...Option) *Client {
	c := &Client{
		appID:     appID,
		appSecret: appSecret,
		handler:   handler,
		domain:    lark.LarkBaseUrl, // 国际版 Lark (open.larksuite.com)
		logLevel:  larkcore.LogLevelInfo,
	}
	for _, opt := range opts {
		opt(c)
	}
	// 飞书 REST 客户端(发群消息 / 编辑消息), 与 WS 长连接共用 appID/secret。
	c.larkClient = lark.NewClient(c.appID, c.appSecret, lark.WithLogLevel(c.logLevel))
	return c
}

// Start 建立 WS 长连接并阻塞, 直到 ctx 取消或连接异常。
func (c *Client) Start(ctx context.Context) error {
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

	// 仅处理文本消息; 后续可扩展 post/image 等富文本里的 URL 抽取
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

	// 群内 @机器人 = RAG 提问入口(方案 A + A2: Kafka 往返, Go 管飞书 I/O)。
	if isBotMentioned(msg) {
		if c.pool == nil {
			slog.Warn("[RAG] pool 未配置, 跳过 @机器人 提问", "chat_id", chatID)
			return nil
		}
		question := cleanBotMention(text)
		slog.Info("[RAG] @bot question received", "message_id", messageID, "chat_id", chatID, "question", question)
		// 异步编排: 不阻塞 WS 事件回调(发思考中 + 写库 + 回填)。
		go c.StartRAG(context.Background(), chatID, question)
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

// botMentionRe 匹配飞书文本里的 @机器人 占位符(形如 @_user_1)。
var botMentionRe = regexp.MustCompile(`@_user_\d+`)

// cleanBotMention 去掉问题文本中的 @机器人 占位符, 还原纯净提问。
func cleanBotMention(text string) string {
	return strings.TrimSpace(botMentionRe.ReplaceAllString(text, ""))
}

// isBotMentioned 判定消息是否 @了本机器人（飞书群 @机器人 = RAG 提问入口）。
// 回调里的是 *larkim.EventMessage; EventMessage.Mentions []*MentionEvent，MentionedType *string（"bot" 表示 @机器人）。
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
