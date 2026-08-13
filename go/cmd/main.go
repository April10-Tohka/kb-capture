// Command gateway — 飞书群驱动个人知识库的 Go 网关(见 docs/feishu_rag_gateway_design.md §M7)。
//
// 装配: config → PG pool → Kafka producer → outbox service → relay → feishu WS → /healthz。
// 启动两个核心 goroutine: feishu ws-listener(收事件) + relay(投 outbox 到 Kafka)。
// 收到 SIGTERM/SIGINT 时 cancel ctx, relay 当前批次处理完后退出, 避免消息丢失/状态不一致。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	lark "github.com/larksuite/oapi-sdk-go/v3"

	"feishu-gateway/internal/bot"
	"feishu-gateway/internal/config"
	"feishu-gateway/internal/feishu"
	"feishu-gateway/internal/kafkaio"
	"feishu-gateway/internal/outbox"
	"feishu-gateway/internal/relay"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg, err := config.Load()
	if err != nil {
		slog.Error("config load failed", "err", err)
		os.Exit(1)
	}

	// 1) PostgreSQL 连接池(gateway schema)
	pool, err := pgxpool.New(ctx, cfg.PGDSN)
	if err != nil {
		slog.Error("postgres connect failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		slog.Error("postgres ping failed", "err", err)
		os.Exit(1)
	}
	slog.Info("✓ postgres connected", "schema", "gateway")

	// 2) Kafka 幂等 producer
	producer := kafkaio.NewProducer([]string{cfg.KafkaBootstrap})
	defer producer.Close()
	slog.Info("✓ kafka producer ready", "bootstrap", cfg.KafkaBootstrap, "topic", kafkaio.TopicRagURLIngest)

	// 3) outbox 服务(判重 + 写 outbox, 同事务原子)
	outboxSvc := outbox.NewService(pool, cfg.DedupCooldownSec, kafkaio.TopicRagURLIngest)

	// 4) poke channel: outbox 入队后立即唤醒 relay, 减少轮询延迟
	poke := make(chan struct{}, 1)

	// 5) feishu EnqueueFunc: feishu.Source → outbox.Source 映射 + 入队 + 非阻塞 poke
	enqueueFunc := func(ctx context.Context, normURL string, src feishu.Source) error {
		outboxSrc := outbox.Source{
			Channel:      src.Channel,
			ChatID:       src.ChatID,
			MessageID:    src.MessageID,
			SenderOpenID: src.SenderOpenID,
		}
		res, err := outboxSvc.EnqueueURL(ctx, normURL, outboxSrc)
		if err != nil {
			return err
		}
		if res.Enqueued {
			pokeNonBlocking(poke)
		}
		return nil
	}

	// 6) relay 后台循环
	relaySvc := relay.NewService(pool, producer, poke,
		cfg.RelayBatchSize, cfg.RelayMaxRetry,
		time.Duration(cfg.RelayPollIntervalMS)*time.Millisecond)
	go relaySvc.Run(ctx)

	// 7) 飞书 WS 长连接 + @机器人问答链路(Go 侧 I/O: 发占位消息/produce request/edit 答案)
	if cfg.FeishuAppID != "" && cfg.FeishuAppSecret != "" {
		// 7a) lark REST client(发消息/edit 消息用, 独立于 WS client)
		larkClient := lark.NewClient(cfg.FeishuAppID, cfg.FeishuAppSecret)
		messenger := bot.NewMessenger(larkClient)

		// 7b) AskFunc: 发"思考中"占位消息 → 拿 message_id → produce rag.query.request
		askFunc := func(ctx context.Context, chatID, question string) error {
			messageID, err := messenger.SendText(ctx, chatID, "正在思考…")
			if err != nil {
				return err
			}
			payload, _ := json.Marshal(map[string]any{
				"message_id": messageID,
				"chat_id":    chatID,
				"question":   question,
				"ask_time":   time.Now().UTC().Format(time.RFC3339),
			})
			if err := producer.Send(ctx, kafkaio.TopicRagQueryRequest, messageID, payload); err != nil {
				slog.Error("produce query request failed", "err", err, "message_id", messageID)
				return err
			}
			slog.Info("query request sent", "message_id", messageID, "chat_id", chatID)
			return nil
		}

		// 7c) response consumer: 消费 rag.query.response → edit 占位消息为答案
		responseConsumer := bot.NewResponseConsumer([]string{cfg.KafkaBootstrap}, messenger)
		go responseConsumer.Run(ctx)
		slog.Info("✓ response consumer started", "topic", kafkaio.TopicRagQueryResponse)

		// 7d) feishu WS(注入 URL 入队 + @机器人问答回调)
		var fsOpts []feishu.Option
		if cfg.FeishuBotOpenID != "" {
			fsOpts = append(fsOpts, feishu.WithBot(cfg.FeishuBotOpenID, askFunc))
			slog.Info("✓ bot @-mention handler enabled", "bot_open_id", cfg.FeishuBotOpenID)
		} else {
			slog.Warn("FEISHU_BOT_OPEN_ID 未配置, 跳过 @机器人问答(仅 URL 入队)")
		}
		fsClient := feishu.NewClient(cfg.FeishuAppID, cfg.FeishuAppSecret, enqueueFunc, fsOpts...)
		go func() {
			if err := fsClient.Start(ctx); err != nil {
				slog.Error("feishu ws stopped", "err", err)
			}
		}()
		slog.Info("✓ feishu ws listener started")
	} else {
		slog.Warn("FEISHU_APP_ID/SECRET 未配置, 跳过飞书 WS (仅 PG/Kafka + relay)")
	}

	// 8) /healthz (M8 会在此追加 /metrics; 当前先满足基础健康检查)
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			slog.Warn("healthz postgres ping failed", "err", err)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("postgres unavailable"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: mux}
	go func() {
		slog.Info("✓ http listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server stopped", "err", err)
		}
	}()

	// 9) 优雅退出
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	slog.Info("shutting down gateway (waiting for relay batch to finish)")
	cancel()
	shutdownCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
	defer c()
	_ = srv.Shutdown(shutdownCtx)
}

// pokeNonBlocking 向 poke 发一个非阻塞信号; 已有待处理信号时不再堆积。
func pokeNonBlocking(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
