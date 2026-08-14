// Package feishu — 飞书接入。
//
// 采用官方 oapi-sdk-go 的 WebSocket 长连接(免公网回调地址, 适合本地开发):
// 应用被添加进群后, 群消息通过长连接推送事件, 由 handler 处理。
package feishu

import (
	"context"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

// Client 封装飞书 WebSocket 长连接客户端。
type Client struct {
	ws *larkws.Client
}

// NewClient 构造长连接客户端, 注册消息接收事件处理。
// 长连接场景下无需 webhook 的 verificationToken / encryptKey, 传空串。
func NewClient(appID, appSecret string, handler *Handler) *Client {
	eventHandler := dispatcher.NewEventDispatcher("", "")
	eventHandler.OnP2MessageReceiveV1(handler.HandleMessage)

	wsClient := larkws.NewClient(appID, appSecret,
		larkws.WithDomain(lark.LarkBaseUrl),
		larkws.WithEventHandler(eventHandler),
		larkws.WithLogLevel(larkcore.LogLevelDebug),
		larkws.WithAutoReconnect(true),
	)
	return &Client{ws: wsClient}
}

// Start 启动长连接并阻塞, 直到 ctx 取消或连接异常退出。
func (c *Client) Start(ctx context.Context) error {
	return c.ws.Start(ctx)
}
