// Package config — 环境变量配置加载。
//
// 运行方式: `cd go && go run ./cmd/gateway`(工作目录为 go/),
// Load 会优先加载工作目录下的 .env 文件(即 go/.env, 见 go/.env.example),
// 已存在的进程环境变量优先, 不会被 .env 覆盖。
package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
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
}

// Load 从环境变量加载配置, 未设置的项使用默认值。
func Load() (*Config, error) {
	loadDotEnv(".env")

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
