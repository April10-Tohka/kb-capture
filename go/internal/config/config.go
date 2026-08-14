// Package config — 环境变量配置加载(见 go/.env.example)。
package config

import (
	"fmt"
	"os"
	"strconv"
)

// Config 汇总网关运行所需的全部配置。
type Config struct {
	// 飞书接入(代码阶段使用)
	LarkAppID     string
	LarkAppSecret string

	// PostgreSQL
	PostgresDSN string

	// Kafka
	KafkaBroker string

	// 应用
	AppEnv           string // topic 环境前缀, 如 dev
	DedupCooldownSec int    // URL 去重冷却窗口(秒)
}

// Load 从环境变量加载配置, 未设置的项使用默认值。
func Load() (*Config, error) {
	cooldown, err := strconv.Atoi(getenv("DEDUP_COOLDOWN_SEC", "3600"))
	if err != nil {
		return nil, fmt.Errorf("config: DEDUP_COOLDOWN_SEC 非法: %w", err)
	}

	dsn := fmt.Sprintf(
		"postgres://%s:%s@%s:%s/%s?sslmode=%s",
		getenv("POSTGRES_USER", "kbuser"),
		getenv("POSTGRES_PASSWORD", "kbpass"),
		getenv("POSTGRES_HOST", "localhost"),
		getenv("POSTGRES_PORT", "5432"),
		getenv("POSTGRES_DB", "kb_capture"),
		getenv("POSTGRES_SSLMODE", "disable"),
	)

	return &Config{
		LarkAppID:        os.Getenv("LARK_APP_ID"),
		LarkAppSecret:    os.Getenv("LARK_APP_SECRET"),
		PostgresDSN:      dsn,
		KafkaBroker:      getenv("KAFKA_BROKER", "localhost:9093"),
		AppEnv:           getenv("APP_ENV", "dev"),
		DedupCooldownSec: cooldown,
	}, nil
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
