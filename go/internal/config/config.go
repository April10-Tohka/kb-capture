// Package config — 加载环境变量(.env), 提供 PG / Kafka / HTTP 连接参数。
// Go 职责(基础设施): 飞书 WS 收事件 + 发群消息; 不写飞书 Wiki / Obsidian。
package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

// Config 聚合所有服务配置。
type Config struct {
	// PostgreSQL (唯一 system of record)
	PGHost     string
	PGPort     string
	PGUser     string
	PGPassword string
	PGDBName   string
	PGSSLMode  string

	// Kafka (broker 列表, 宿主进程直连 localhost:9092)
	KafkaBrokers []string

	// 飞书 (WS 长连接收事件; Go 不写 Wiki/Obsidian)
	LarkAppID     string
	LarkAppSecret string

	// HTTP 健康检查/未来 /metrics 端点
	HTTPAddr string

	// Phase 4 后台轮询参数(秒)
	RelayIntervalSec    int // relay 扫 outbox 的间隔, 默认 2
	CompensateIntervalSec int // 补偿扫描 sync 失败的间隔, 默认 30
	SchedulerIntervalSec  int // 重试调度扫 retry_scheduled 的间隔, 默认 10
	BatchSize           int // 每次轮询处理上限, 默认 200
}

// Load 读取 .env(兼容多候选路径, 方便从 go/ 或仓库根运行), 再回退到进程环境变量。
func Load() (*Config, error) {
	candidates := []string{".env", "../deploy/.env", "../../deploy/.env", "deploy/.env"}
	for _, c := range candidates {
		_ = godotenv.Load(c) // 找不到或已加载都忽略错误
	}

	get := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		return def
	}

	cfg := &Config{
		PGHost:     get("POSTGRES_HOST", "localhost"),
		PGPort:     get("POSTGRES_PORT", "5432"),
		PGUser:     get("POSTGRES_USER", "kbuser"),
		PGPassword: get("POSTGRES_PASSWORD", "kbpass"),
		PGDBName:   get("POSTGRES_DB", "kb_capture"),
		PGSSLMode:  get("POSTGRES_SSLMODE", "disable"),

		// 兼容 KAFKA_BROKERS(逗号分隔) 与 KAFKA_BROKER(单数)
		KafkaBrokers: splitBrokers(get("KAFKA_BROKERS", get("KAFKA_BROKER", "localhost:9092"))),

		LarkAppID:     get("LARK_APP_ID", ""),
		LarkAppSecret: get("LARK_APP_SECRET", ""),

		HTTPAddr: get("HTTP_ADDR", ":8080"),

		RelayIntervalSec:     atoiDefault(get("RELAY_INTERVAL_SEC", "2"), 2),
		CompensateIntervalSec: atoiDefault(get("COMPENSATE_INTERVAL_SEC", "30"), 30),
		SchedulerIntervalSec:  atoiDefault(get("SCHEDULER_INTERVAL_SEC", "10"), 10),
		BatchSize:            atoiDefault(get("BATCH_SIZE", "200"), 200),
	}
	return cfg, nil
}

// PGConnString 返回 pgxpool 使用的连接串。
func (c *Config) PGConnString() string {
	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=%s",
		c.PGUser, c.PGPassword, c.PGHost, c.PGPort, c.PGDBName, c.PGSSLMode)
}

func splitBrokers(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		out = []string{"localhost:9092"}
	}
	return out
}

// atoiDefault 解析整数, 失败回退默认值。
func atoiDefault(s string, def int) int {
	n := 0
	for _, c := range s {
		if c < '0' || c > '9' {
			return def
		}
		n = n*10 + int(c-'0')
	}
	if n <= 0 {
		return def
	}
	return n
}
