#!/usr/bin/env bash
# 启动 Go 网关(feishu-gateway): 飞书 WS 长连接 + relay 投递 rag.url.ingest
# 用法: bash ~/kb-capture/scripts/start_go.sh   (前台运行, Ctrl+C 停止)
# 依赖: deploy/ 的 postgres + kafka 已起, 且已应用 gateway schema(见 README.md 快速开始)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/../feishu-gateway"

# 可选: 自动加载 .env(godotenv 也会加载, 这里 export 便于 go run 直接读到)
if [ -f .env ]; then
  set -a
  . ./.env
  set +a
fi

echo "==> 启动 feishu-gateway (go run ./cmd/gateway)"
exec go run ./cmd/gateway
