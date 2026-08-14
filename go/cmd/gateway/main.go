// Package main — 飞书网关入口。
//
// 当前里程碑: 加载配置 → 连接 PostgreSQL → 启动 outbox relay 后台循环
// (投递 outbox_events 到 dev.kb-lib.article.submitted.v1)。
//
// 数据入口(URL 归一化 → 判重 → 建 articles 行 → 写 outbox)已封装在
// outbox.Service.EnqueueURL, 下一步里程碑由飞书事件 handler 调用。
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
	"kb-capture/gateway/internal/kafkaio"
	"kb-capture/gateway/internal/relay"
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
	poke := make(chan struct{}, 1)
	relaySvc := relay.NewService(pool, producer, poke, 100, 10, 2*time.Second)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go relaySvc.Run(ctx)

	slog.Info("gateway started", "app_env", cfg.AppEnv, "topic", topic)

	<-ctx.Done()
	slog.Info("gateway shutting down")
}
