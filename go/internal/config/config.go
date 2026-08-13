// Package config — 环境变量加载与校验(见设计文档 §2.6)。
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

// Config 持有网关运行所需的全部配置。
type Config struct {
	FeishuAppID         string
	FeishuAppSecret     string
	FeishuBotOpenID     string // 机器人 open_id, 用于判断 @本机器人(在线问答); 空则不处理 @
	PGDSN               string
	KafkaBootstrap      string
	DedupCooldownSec    int
	RelayPollIntervalMS int
	RelayBatchSize      int
	RelayMaxRetry       int
	HTTPAddr            string
}

// Load 从环境变量(可选地先加载 .env)构造 Config 并做必填校验。
//
// 飞书凭证同时兼容 FEISHU_APP_ID/SECRET(设计文档命名)与 LARK_APP_ID/SECRET
// (现有 deploy/.env 命名), 优先读 FEISHU_*; 二者都没有时仅告警, 不阻断启动
// (便于在仅调试 PG/Kafka/relay 链路时跳过飞书接入)。
func Load() (Config, error) {
	// .env 可选: 文件不存在不报错, 不覆盖已有环境变量。
	_ = godotenv.Load()

	cfg := Config{
		FeishuAppID:         firstNonEmpty(os.Getenv("FEISHU_APP_ID"), os.Getenv("LARK_APP_ID")),
		FeishuAppSecret:     firstNonEmpty(os.Getenv("FEISHU_APP_SECRET"), os.Getenv("LARK_APP_SECRET")),
		FeishuBotOpenID:     firstNonEmpty(os.Getenv("FEISHU_BOT_OPEN_ID"), os.Getenv("LARK_BOT_OPEN_ID")),
		PGDSN:               os.Getenv("PG_DSN"),
		KafkaBootstrap:      envStr("KAFKA_BOOTSTRAP", "localhost:9092"),
		DedupCooldownSec:    envInt("DEDUP_COOLDOWN_SECONDS", 86400),
		RelayPollIntervalMS: envInt("RELAY_POLL_INTERVAL_MS", 500),
		RelayBatchSize:      envInt("RELAY_BATCH_SIZE", 100),
		RelayMaxRetry:       envInt("RELAY_MAX_RETRY", 10),
		HTTPAddr:            envStr("HTTP_ADDR", ":8081"),
	}

	if cfg.PGDSN == "" {
		return cfg, errors.New("config: PG_DSN is required")
	}
	if cfg.KafkaBootstrap == "" {
		return cfg, errors.New("config: KAFKA_BOOTSTRAP is required")
	}
	if cfg.DedupCooldownSec <= 0 {
		return cfg, fmt.Errorf("config: DEDUP_COOLDOWN_SECONDS must be > 0, got %d", cfg.DedupCooldownSec)
	}
	if cfg.RelayBatchSize <= 0 {
		return cfg, fmt.Errorf("config: RELAY_BATCH_SIZE must be > 0, got %d", cfg.RelayBatchSize)
	}
	return cfg, nil
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if v != "" {
			return v
		}
	}
	return ""
}
