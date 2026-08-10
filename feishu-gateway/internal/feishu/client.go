package feishu

import (
	"context"
	"log/slog"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

// Client 封装飞书 WS 长连接。收群消息后:
//   - @本机器人 → 走问答链路(AskFunc, 发占位消息 + produce rag.query.request)
//   - 含 URL → 走离线入队(EnqueueFunc)
type Client struct {
	appID      string
	appSecret  string
	enqueue    EnqueueFunc
	askFunc    AskFunc   // @机器人问答回调; nil 则不处理 @机器人
	botOpenID  string    // 本机器人 open_id, 用于判断消息是否 @了本机器人; 空则不处理
	domain     string    // 飞书开放平台域名
	logLevel   larkcore.LogLevel
}

// Option 调整 Client 的可选行为。
type Option func(*Client)

// WithDomain 设置开放平台域名(默认中国飞书 open.feishu.cn; 国际版 Lark 传 lark.LarkBaseUrl)。
func WithDomain(domain string) Option { return func(c *Client) { c.domain = domain } }

// WithLogLevel 设置 SDK 内部日志级别。
func WithLogLevel(level larkcore.LogLevel) Option { return func(c *Client) { c.logLevel = level } }

// WithBot 设置 @机器人问答回调 + 机器人 open_id(用于判断消息是否 @了本机器人)。
func WithBot(botOpenID string, askFunc AskFunc) Option {
	return func(c *Client) { c.botOpenID = botOpenID; c.askFunc = askFunc }
}

// NewClient 构造飞书 WS 客户端。enqueue 为归一化 URL 的入队回调(由 main 注入 outbox 服务)。
func NewClient(appID, appSecret string, enqueue EnqueueFunc, opts ...Option) *Client {
	c := &Client{
		appID:     appID,
		appSecret: appSecret,
		enqueue:   enqueue,
		domain:    lark.FeishuBaseUrl, // 中国飞书; 国际版 Lark 用 WithDomain(lark.LarkBaseUrl)
		logLevel:  larkcore.LogLevelInfo,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Start 建立 WS 长连接并阻塞, 直到 ctx 取消或连接异常(SDK 自带断线重连)。
func (c *Client) Start(ctx context.Context) error {
	dispatcher := dispatcher.NewEventDispatcher("", "").
		OnP2MessageReceiveV1(c.handleMessage)

	wsClient := larkws.NewClient(c.appID, c.appSecret,
		larkws.WithDomain(c.domain),
		larkws.WithEventHandler(dispatcher),
		larkws.WithLogLevel(c.logLevel),
	)
	slog.Info("feishu ws connecting", "app_id", c.appID, "domain", c.domain)
	return wsClient.Start(ctx)
}
