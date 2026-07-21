package feishu

import (
	"context"
	"encoding/json"
	"fmt"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// thinkingText 是 @机器人 后先发的占位消息, 表示正在检索。
const thinkingText = "正在检索知识库思考中...请稍等！"

// SendThinking 发一条"思考中"文本消息到群(chat_id), 返回飞书 message_id。
// idempotencyUUID 用作飞书 CreateMessage 的 Uuid, Go 重发时幂等(不会重复炸出"思考中")。
func (c *Client) SendThinking(ctx context.Context, chatID, idempotencyUUID string) (string, error) {
	content, err := json.Marshal(map[string]string{"text": thinkingText})
	if err != nil {
		return "", fmt.Errorf("marshal thinking content: %w", err)
	}
	req := larkim.NewCreateMessageReqBuilder().
		ReceiveIdType("chat_id").
		Body(larkim.NewCreateMessageReqBodyBuilder().
			ReceiveId(chatID).
			MsgType("text").
			Content(string(content)).
			Uuid(idempotencyUUID).
			Build()).
		Build()

	resp, err := c.larkClient.Im.V1.Message.Create(ctx, req)
	if err != nil {
		return "", fmt.Errorf("feishu create message: %w", err)
	}
	if !resp.Success() {
		return "", fmt.Errorf("feishu create message failed (not success)")
	}
	if resp.Data == nil || resp.Data.MessageId == nil {
		return "", fmt.Errorf("feishu create message: empty message_id in response")
	}
	return *resp.Data.MessageId, nil
}

// PatchText 整体替换一条已有文本消息的 content 为 text。
// 飞书编辑消息是整体替换(非追加), 与 RAG 结果回填语义一致。
func (c *Client) PatchText(ctx context.Context, messageID, text string) error {
	content, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return fmt.Errorf("marshal patch content: %w", err)
	}
	req := larkim.NewUpdateMessageReqBuilder().
		MessageId(messageID).
		Body(larkim.NewUpdateMessageReqBodyBuilder().
			MsgType("text").
			Content(string(content)).
			Build()).
		Build()

	resp, err := c.larkClient.Im.V1.Message.Update(ctx, req)
	if err != nil {
		return fmt.Errorf("feishu update message: %w", err)
	}
	if !resp.Success() {
		return fmt.Errorf("feishu update message failed (not success)")
	}
	return nil
}
