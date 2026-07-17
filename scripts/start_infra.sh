#!/usr/bin/env bash
# 启动基础设施：docker-compose（PostgreSQL / Kafka / Qdrant / migrate / AKHQ）
# 用法（终端 1）：bash ~/kb-capture/scripts/start_infra.sh
# 前台运行 + Ctrl+C 停止整个 compose 栈。
#
# 若想让终端不被占用（后台运行），把下面这行改成：
#   docker compose --env-file deploy/.env -f deploy/docker-compose.yml up -d
set -euo pipefail

# 切到仓库根目录 ~/kb-capture（无论从哪执行脚本）
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

echo "==> 启动 docker-compose (postgres/kafka/qdrant/migrate/akhq)"
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up

echo "==> compose 已停止"
