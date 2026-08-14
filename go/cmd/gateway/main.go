// Package main — 飞书网关入口。
//
// 启动流程: 加载配置 → 连接 PostgreSQL → 构建 outbox 服务(URL 归一化→判重→
// 建 articles 行→写 outbox) → 启动 outbox relay 后台循环 → 启动飞书
// WebSocket 长连接监听群消息, 消息内 URL 由 outbox 服务入队。
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"kb-capture/gateway/internal/config"
	"kb-capture/gateway/internal/feishu"
	"kb-capture/gateway/internal/kafkaio"
	"kb-capture/gateway/internal/outbox"
	"kb-capture/gateway/internal/relay"
	"kb-capture/gateway/internal/rescue"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("load config", "err", err)
		os.Exit(1)
	}

	pool, err := pgxpool.New(context.Background(), cfg.PostgresDSN)
	if err != nil {
		slog.Error("connect postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	producer, err := kafkaio.NewProducer([]string{cfg.KafkaBroker})
	if err != nil {
		slog.Error("new kafka producer", "err", err)
		os.Exit(1)
	}
	defer producer.Close()

	topic := kafkaio.FormatTopic(cfg.AppEnv, kafkaio.TopicSubmitted)
	outboxSvc := outbox.NewService(pool, cfg.DedupCooldownSec, topic)
	poke := make(chan struct{}, 1)
	relaySvc := relay.NewService(pool, producer, poke, 100, 10, 2*time.Second)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go relaySvc.Run(ctx)

	// 补偿(救援): 重新投递卡在 pending 且消息将死的文章(Python 未消费时保证消息始终新鲜)
	if cfg.RescueEnabled {
		rescueSvc := rescue.NewService(pool, topic, cfg.RescueInterval, cfg.RescueAfter)
		go rescueSvc.Run(ctx)
	}

	// 飞书接入(长连接); 未配置凭据时跳过, 仅运行 relay
	if cfg.LarkAppID != "" && cfg.LarkAppSecret != "" {
		fh := feishu.NewHandler(outboxSvc)
		fclient := feishu.NewClient(cfg.LarkAppID, cfg.LarkAppSecret, fh)
		go func() {
			if err := fclient.Start(ctx); err != nil {
				slog.Error("feishu ws client stopped", "err", err)
			}
		}()
		slog.Info("feishu ws listener started")
	} else {
		slog.Warn("LARK_APP_ID/LARK_APP_SECRET 未配置, 跳过飞书接入(仅运行 relay)")
	}

	slog.Info("gateway started", "app_env", cfg.AppEnv, "topic", topic)

	<-ctx.Done()
	slog.Info("gateway shutting down")
}
