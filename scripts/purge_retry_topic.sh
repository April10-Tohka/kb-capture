#!/usr/bin/env bash
# 一键清理 article.tasks.retry 积压（用于修复 retry_count 不递增导致的无限循环后）
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ENV_FILE="$SCRIPT_DIR/../deploy/.env"

if [ -f "$ENV_FILE" ]; then
  # shellcheck disable=SC1090
  source "$ENV_FILE"
fi

POSTGRES_USER="${POSTGRES_USER:-kb_user}"
POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-kb_pass}"
POSTGRES_DB="${POSTGRES_DB:-kb_capture}"
POSTGRES_HOST="${POSTGRES_HOST:-localhost}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"

echo "⚠️  本脚本会执行一次性清理："
echo "    1. 删除并重建 Kafka topic: article.tasks.retry"
echo "    2. 重置 PostgreSQL 中 status != 'dead' 任务的 retry_count = 0"
echo "    3. 将 status = 'failed' 的任务重置为 'pending'（后续重新投递可重试）"
echo ""
read -r -p "确定执行？输入 yes: " confirm
if [ "$confirm" != "yes" ]; then
    echo "已取消"
    exit 0
fi

# 1. 删除 retry topic（忽略不存在错误）
echo "==> 删除 topic article.tasks.retry ..."
docker exec kb-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 \
    --delete \
    --topic article.tasks.retry 2>/dev/null || true

sleep 2

# 2. 重建 retry topic（与 init-topics.sh 保持一致）
echo "==> 重建 topic article.tasks.retry ..."
docker exec kb-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 \
    --create \
    --if-not-exists \
    --topic article.tasks.retry \
    --partitions 3 \
    --replication-factor 1

# 3. 重置 DB retry_count / status（用容器内 psql，避免宿主机未安装客户端）
echo "==> 重置 tasks.retry_count 与 failed 状态 ..."
docker exec -e PGPASSWORD="$POSTGRES_PASSWORD" kb-postgres psql \
    -h localhost -p 5432 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
UPDATE tasks
SET retry_count = 0,
    status = CASE WHEN status = 'failed' THEN 'pending' ELSE status END,
    updated_at = now()
WHERE status != 'dead';
" 2>/dev/null || echo "⚠️  DB 重置失败，请检查 PostgreSQL 连接与凭据"

echo "✅ 清理完成。请重新启动 Python worker（含 worker_retry.py）。"
