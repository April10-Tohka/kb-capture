// Command go-service — 知识库素材抓取助手的基础设施服务。
//
// Phase 4: 在 Phase 3(校验 + 去重 + Outbox 双写) 之上, 加入三个后台循环:
//   - relay:       扫 outbox(pending) -> 投递 Kafka -> 标 sent
//   - scheduler:   扫 tasks(retry_scheduled 且到期) -> 写新 outbox + 翻 pending(Postgres 调度式重试)
//   - compensate:  扫 notes(sync_*_status='failed') -> 发 article.sync -> 翻 failed->pending(补偿重推)
//
// 职责边界: Go 绝不写飞书 Wiki / Obsidian —— 写那是 Python 的活; Go 只发事件。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"kb-capture/internal/compensate"
	"kb-capture/internal/config"
	"kb-capture/internal/db"
	"kb-capture/internal/feishu"
	"kb-capture/internal/ingest"
	kafkaclient "kb-capture/internal/kafka"
	"kb-capture/internal/relay"
	"kb-capture/internal/scheduler"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg, err := config.Load()
	if err != nil {
		slog.Error("config load failed", "err", err)
		os.Exit(1)
	}

	// 1) PostgreSQL 连接池
	pool, err := db.NewPool(ctx, cfg.PGConnString())
	if err != nil {
		slog.Error("postgres connect failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	slog.Info("✓ postgres connected")

	// 2) Kafka 生产者
	//    - relayProducer: 用 PublishToTopic 按 outbox 记录的 topic 动态投递(空 topic 仅占位)。
	//    - syncProducer: 绑定 article.sync, 供 compensation 扫描使用 Publish。
	relayProducer := kafkaclient.NewProducer(cfg.KafkaBrokers, kafkaclient.TopicArticleTasks)
	defer relayProducer.Close()
	syncProducer := kafkaclient.NewProducer(cfg.KafkaBrokers, kafkaclient.TopicArticleSync)
	defer syncProducer.Close()
	// Phase 8: 飞书命令转发（Go 仅做传输，Python 侧 feishu.commands 消费者解析+回复发飞书）
	commandProducer := kafkaclient.NewProducer(cfg.KafkaBrokers, kafkaclient.TopicFeishuCommands)
	defer commandProducer.Close()

	// 3) Kafka 往返自测
	if err := kafkaSelfTest(ctx, relayProducer, cfg.KafkaBrokers); err != nil {
		slog.Error("kafka self-test failed", "err", err)
		os.Exit(1)
	}
	slog.Info("✓ kafka connected (publish+consume round-trip)")

	// 4) ingest 服务(校验 + url_hash 去重 + Outbox 双写)
	ingestSvc := ingest.New(pool)

	// 5) Phase 4 三个后台循环
	relaySvc := relay.New(pool, relayProducer, cfg.BatchSize, time.Duration(cfg.RelayIntervalSec)*time.Second)
	compSvc := compensate.New(pool, syncProducer, cfg.BatchSize, time.Duration(cfg.CompensateIntervalSec)*time.Second)
	schedSvc := scheduler.New(pool, cfg.BatchSize, time.Duration(cfg.SchedulerIntervalSec)*time.Second)
	go relaySvc.Run(ctx)
	go compSvc.Run(ctx)
	go schedSvc.Run(ctx)

	// 6) 飞书 WS 长连接(收事件 + 抽取 URL)
	if cfg.LarkAppID != "" && cfg.LarkAppSecret != "" {
		// feishuHandler 作为闭包, 捕获 ingestSvc。
		feishuHandler := func(ctx context.Context, msg feishu.Message) error {
			// Phase 8: 命令优先 —— 命令消息转发到 feishu.commands, 不再走 URL 摄取
			if feishu.IsCommand(msg.Text) {
				payload, err := json.Marshal(map[string]string{
					"chat_id":    msg.ChatID,
					"chat_type":  msg.ChatType,
					"message_id": msg.MessageID,
					"text":       msg.Text,
				})
				if err != nil {
					slog.Error("marshal command payload failed", "err", err)
					return nil
				}
				if err := commandProducer.Publish(ctx, msg.MessageID, payload); err != nil {
					slog.Error("forward feishu command failed", "err", err)
				} else {
					slog.Info("feishu command forwarded", "chat_id", msg.ChatID, "text", msg.Text)
				}
				return nil
			}
			if len(msg.URLs) == 0 {
				slog.Info("feishu message without url", "chat_id", msg.ChatID, "msg_id", msg.MessageID, "type", msg.MessageType)
				return nil
			}
			for _, u := range msg.URLs {
				meta := ingest.Meta{
					ChatID:    msg.ChatID,
					ChatType:  msg.ChatType,
					MessageID: msg.MessageID,
				}
				res, err := ingestSvc.Submit(ctx, u, meta)
				if err != nil {
					slog.Error("ingest failed", "url", u, "err", err)
					continue
				}
				if res.Duplicate {
					slog.Info("duplicate url skipped (already enqueued)", "url", u)
					continue
				}
				slog.Info("url enqueued", "url", u, "task_id", res.TaskID)
			}
			return nil
		}
		fsClient := feishu.NewClient(cfg.LarkAppID, cfg.LarkAppSecret, feishuHandler)
		go func() {
			if err := fsClient.Start(ctx); err != nil {
				slog.Error("feishu ws stopped", "err", err)
			}
		}()
	} else {
		slog.Warn("LARK_APP_ID/SECRET 未配置, 跳过飞书 WS 连接(仅 PG/Kafka + 后台循环)")
	}

	// 7) 健康检查端点(后续 /metrics 也挂这里)
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server stopped", "err", err)
		}
	}()

	// 8) 优雅退出
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	slog.Info("shutting down go-service")
	cancel() // 触发飞书 WS 断开 + 三个后台循环退出
	shutdownCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
	defer c()
	_ = srv.Shutdown(shutdownCtx)
}

// kafkaSelfTest 发布一条以唯一 key 分区的 probe 消息, 并消费回来验证链路通。
func kafkaSelfTest(ctx context.Context, p *kafkaclient.Producer, brokers []string) error {
	key := fmt.Sprintf("probe-%d", time.Now().UnixNano())
	probe := map[string]string{"probe": "phase1", "key": key, "ts": time.Now().UTC().Format(time.RFC3339)}
	val, err := json.Marshal(probe)
	if err != nil {
		return err
	}
	if err := p.Publish(ctx, key, val); err != nil {
		return fmt.Errorf("publish probe: %w", err)
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       kafkaclient.TopicArticleTasks,
		GroupID:     "phase1-probe-" + key,
		StartOffset: kafka.FirstOffset,
	})
	defer r.Close()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		msgCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		m, err := r.ReadMessage(msgCtx)
		cancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			return fmt.Errorf("consume probe: %w", err)
		}
		if string(m.Key) == key {
			slog.Info("kafka round-trip ok", "key", key)
			return nil
		}
	}
	return fmt.Errorf("probe message not consumed within timeout")
}
