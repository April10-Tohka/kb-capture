#!/usr/bin/env bash
# 重新生成 schema/snapshot.sql: 先跑 migrate(强制重建 migrate 服务应用最新迁移),
# 再用 pg_dump 导出 gateway+rag schema 的完整结构(不含数据), 覆盖 schema/snapshot.sql。
#
# 运行环境: WSL Debian 内(需要 docker 能访问 deploy/docker-compose.yml 的 PG)。
# 用法: bash ~/kb-capture/scripts/update_snapshot.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$SCRIPT_DIR/.."
cd "$ROOT"

# 加载 compose 级 env(取 POSTGRES_USER/POSTGRES_DB)
if [ -f deploy/.env ]; then
  set -a
  . deploy/.env
  set +a
fi
: "${POSTGRES_USER:?deploy/.env 缺 POSTGRES_USER}"
: "${POSTGRES_DB:?deploy/.env 缺 POSTGRES_DB}"

COMPOSE="docker compose --env-file deploy/.env -f deploy/docker-compose.yml"

echo "==> 1/3 强制重跑 migrate 服务(应用 deploy/migrations 最新迁移)"
$COMPOSE up -d --force-recreate migrate

echo "==> 2/3 等待 migrate 落库..."
# migrate 是一次性容器, up 后立即执行; 给它几秒完成
sleep 4
if ! $COMPOSE ps migrate | grep -q "Exited 0\|completed"; then
  echo "!! migrate 服务可能未成功完成, 请用 '$COMPOSE logs migrate' 排查"
  echo "!! (仍会尝试 pg_dump, 但快照可能是旧结构)"
fi

echo "==> 3/3 pg_dump 导出 gateway+rag schema(仅结构) -> schema/snapshot.sql"
mkdir -p schema
$COMPOSE exec -T postgres \
  pg_dump --schema-only --no-owner --schema=gateway --schema=rag \
  -U "$POSTGRES_USER" -d "$POSTGRES_DB" > schema/snapshot.sql

echo "==> 完成: schema/snapshot.sql 已更新"
echo "    (含 gateway + rag 两个 schema 的完整表/索引/触发器结构, 不含数据)"
