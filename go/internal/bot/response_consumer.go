package bot

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/segmentio/kafka-go"

	"feishu-gateway/internal/kafkaio"
)

// Citation 是 rag.query.response 里 citations 数组元素。
type Citation struct {
	Index int    `json:"index"`
	URL   string `json:"url"`
	Title string `json:"title"`
}

// responseMsg 是 rag.query.response 的消息体(见 contracts/kafka_topics.md)。
type responseMsg struct {
	MessageID  string      `json:"message_id"`
	Status     string      `json:"status"` // answered / no_result / error
	Answer     string      `json:"answer"`
	Citations  []Citation  `json:"citations"`
	Intent     string      `json:"intent"`
	LatencyMS  int         `json:"latency_ms"`
}

// ResponseConsumer 消费 rag.query.response, edit 对应占位消息为最终答案。
type ResponseConsumer struct {
	reader    *kafka.Reader
	messenger *Messenger
}

// NewResponseConsumer 构造消费者。brokers 形如 []string{"localhost:9093"}。
func NewResponseConsumer(brokers []string, messenger *Messenger) *ResponseConsumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    kafkaio.TopicRagQueryResponse,
		GroupID:  "feishu-gateway-response",
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	return &ResponseConsumer{reader: r, messenger: messenger}
}

// Run 阻塞消费, 直到 ctx 取消。
func (rc *ResponseConsumer) Run(ctx context.Context) {
	slog.Info("response consumer started", "topic", kafkaio.TopicRagQueryResponse)
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		msg, err := rc.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Warn("response consumer read failed", "err", err)
			continue
		}
		var resp responseMsg
		if err := json.Unmarshal(msg.Value, &resp); err != nil {
			slog.Warn("response unmarshal failed", "err", err, "key", string(msg.Key))
			continue
		}
		text := renderResponse(resp)
		if err := rc.messenger.EditText(ctx, resp.MessageID, text); err != nil {
			slog.Error("edit message failed", "err", err, "message_id", resp.MessageID)
			continue
		}
		slog.Info("response delivered", "message_id", resp.MessageID, "status", resp.Status,
			"latency_ms", resp.LatencyMS)
	}
}

// Close 释放底层 reader。
func (rc *ResponseConsumer) Close() error {
	return rc.reader.Close()
}

// renderResponse 按 status 渲染最终飞书消息文本(含来源链接)。
func renderResponse(r responseMsg) string {
	switch r.Status {
	case "answered":
		var b strings.Builder
		b.WriteString(r.Answer)
		if len(r.Citations) > 0 {
			b.WriteString("\n\n来源:")
			for _, c := range r.Citations {
				title := c.Title
				if title == "" {
					title = c.URL
				}
				fmt.Fprintf(&b, "\n[%d] %s %s", c.Index, title, c.URL)
			}
		}
		return b.String()
	case "no_result":
		if r.Answer != "" {
			return r.Answer
		}
		return "知识库中未找到相关内容。"
	case "error":
		return "问答服务暂时异常, 请稍后重试。"
	default:
		return r.Answer
	}
}
