#!/usr/bin/env bash
# 启动 Go 基础设施服务（飞书 WS 长连接 + relay + scheduler + compensate）
# 用法（终端 2）：bash ~/kb-capture/scripts/start_go.sh
# 前台运行 + Ctrl+C 停止。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/../go"

echo "==> 启动 go-service (go run ./cmd/go-service)"
exec go run ./cmd/go-service
