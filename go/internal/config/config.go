// Package config — 环境变量配置加载。
//
// 运行方式: `cd go && go run ./cmd/gateway`(工作目录为 go/),
// Load 按 APP_ENV 加载对称命名的环境变量文件 `.env.{env}`(默认 dev, 即 go/.env.dev;
// 见 go/.env.example 与 go/.env.prod.example), 已存在的进程环境变量优先, 不会被文件覆盖。
// 容器化部署(compose go-gateway)时全部配置经环境变量注入, 工作目录无 .env 文件,
// loadDotEnv 静默跳过, 不影响运行。
package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config 汇总网关运行所需的全部配置。
type Config struct {
	// 飞书接入
	LarkAppID     string
	LarkAppSecret string

	// PostgreSQL
	PostgresDSN string

	// Kafka
	KafkaBroker string

	// 应用
	AppEnv           string // topic 环境前缀, 如 dev
	DedupCooldownSec int    // URL 去重冷却窗口(秒)

	// 补偿(救援): 重新投递卡在 pending 且消息将死的文章
	RescueEnabled  bool          // 是否启用救援循环
	RescueInterval time.Duration // 救援扫描周期
	RescueAfter    time.Duration // 距上次投递超过该时长即判定消息将死(须小于 Kafka 保留期)
}

// Load 从环境变量加载配置, 未设置的项使用默认值。
func Load() (*Config, error) {
	// 对称命名: 按 APP_ENV 加载 .env.{env}(默认 dev → .env.dev); 文件不存在时静默跳过。
	// 容器内 APP_ENV 由 compose 注入, 工作目录无 .env 文件, 纯环境变量运行。
	loadDotEnv(".env." + getenv("APP_ENV", "dev"))

	cooldown, err := strconv.Atoi(getenv("DEDUP_COOLDOWN_SEC", "3600"))
	if err != nil {
		return nil, fmt.Errorf("config: DEDUP_COOLDOWN_SEC 非法: %w", err)
	}

	rescueEnabled, err := strconv.ParseBool(getenv("RESCUE_ENABLED", "true"))
	if err != nil {
		return nil, fmt.Errorf("config: RESCUE_ENABLED 非法: %w", err)
	}
	rescueInterval, err := time.ParseDuration(getenv("RESCUE_INTERVAL", "6h"))
	if err != nil {
		return nil, fmt.Errorf("config: RESCUE_INTERVAL 非法: %w", err)
	}
	rescueAfter, err := time.ParseDuration(getenv("RESCUE_AFTER", "144h")) // 默认 6 天, 保活优先
	if err != nil {
		return nil, fmt.Errorf("config: RESCUE_AFTER 非法: %w", err)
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
		RescueEnabled:    rescueEnabled,
		RescueInterval:   rescueInterval,
		RescueAfter:      rescueAfter,
	}, nil
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// loadDotEnv 加载 KEY=VALUE 格式的环境变量文件(若存在)。
// 规则: 忽略空行与 # 注释; 支持 export 前缀; 去除成对引号;
// 已存在的进程环境变量优先, 不会被文件覆盖; 文件不存在时静默跳过。
func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")

		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		val := strings.TrimSpace(v)
		// 去除成对引号
		if len(val) >= 2 && (val[0] == '"' || val[0] == '\'') && val[len(val)-1] == val[0] {
			val = val[1 : len(val)-1]
		} else if i := strings.Index(val, " #"); i >= 0 {
			// 未加引号的值去除行内注释(以 " #" 分隔, URL 中的 # 不受影响)
			val = strings.TrimSpace(val[:i])
		}
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
	// .env 为可选配置文件, 读取错误忽略(尽力而为)
	_ = scanner.Err()
}
