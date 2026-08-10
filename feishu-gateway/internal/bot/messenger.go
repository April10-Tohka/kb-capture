// Package bot — 飞书 REST 消息发送/编辑 + rag.query.response 消费(见 docs/rag_online_pipeline.md §2)。
//
// 在线问答链路的 Go 侧: @机器人提问 → 发"思考中"占位消息 → produce rag.query.request;
// 消费 rag.query.response → edit 占位消息为最终答案。本包只做飞书 I/O, 不碰 RAG 逻辑。
package bot

import (
	"context"
	"encoding/json"
	"fmt"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// Messenger 封装飞书 IM REST: 发文本消息 + 编辑已发消息。
type Messenger struct {
	client *lark.Client
}

// NewMessenger 构造 Messenger。client 由 lark.NewClient(appID, appSecret) 创建(纯 REST, 不带 WS)。
func NewMessenger(client *lark.Client) *Messenger {
	return &Messenger{client: client}
}

// SendText 在指定 chat 发一条 text 消息, 返回新消息 id(供后续 edit)。
func (m *Messenger) SendText(ctx context.Context, chatID, text string) (string, error) {
	content, _ := json.Marshal(map[string]string{"text": text})
	req := larkim.NewCreateMessageReqBuilder().
		ReceiveIdType("chat_id").
		Body(larkim.NewCreateMessageReqBodyBuilder().
			ReceiveId(chatID).
			MsgType("text").
			Content(string(content)).
			Build()).
		Build()
	resp, err := m.client.Im.Message.Create(ctx, req)
	if err != nil {
		return "", fmt.Errorf("bot: send message: %w", err)
	}
	if !resp.Success() {
		return "", fmt.Errorf("bot: send message failed: code=%d msg=%s", resp.Code, resp.Msg)
	}
	if resp.Data == nil || resp.Data.MessageId == nil {
		return "", fmt.Errorf("bot: send message returned no message_id")
	}
	return *resp.Data.MessageId, nil
}

// EditText 编辑一条已发送的 text 消息内容(整条替换)。
func (m *Messenger) EditText(ctx context.Context, messageID, text string) error {
	content, _ := json.Marshal(map[string]string{"text": text})
	req := larkim.NewPatchMessageReqBuilder().
		MessageId(messageID).
		Body(larkim.NewPatchMessageReqBodyBuilder().
			Content(string(content)).
			Build()).
		Build()
	resp, err := m.client.Im.Message.Patch(ctx, req)
	if err != nil {
		return fmt.Errorf("bot: edit message: %w", err)
	}
	if !resp.Success() {
		return fmt.Errorf("bot: edit message failed: code=%d msg=%s", resp.Code, resp.Msg)
	}
	return nil
}
