#!/usr/bin/env bash
# 启动 RAG 在线阶段(Python rag_online, 见 docs/rag_online_pipeline.md):
#   - consumer.py                [QUERY]   消费 rag.query.request → 意图→hybrid检索→rerank→生成 → rag.query.response
#   - logging_consumer.py        [LOG]     消费 rag.query.log → 写 rag.query_log
#   - index_sync/incremental.py  [ESSYNC]  消费 rag.url.completed → ES 增量同步
# 独立 venv(rag_online 有 FlagEmbedding/elasticsearch 等离线不需要的依赖)。
# 用法: bash ~/kb-capture/scripts/start_online.sh    前台运行, Ctrl+C 退出全部。
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/../rag_online"

if [ ! -d venv ]; then
  echo "!! venv 不存在, 请先在 rag_online/ 下执行:"
  echo "   python -m venv venv && source venv/bin/activate && pip install -r requirements.txt"
  exit 1
fi
# shellcheck disable=SC1091
source venv/bin/activate

LOG_DIR="$SCRIPT_DIR/.logs"
mkdir -p "$LOG_DIR"
PIDS=()

run_with_prefix() {
  local prefix="$1"; shift
  PYTHONUNBUFFERED=1 "$@" > >(sed -u "s/^/[$prefix] /" | tee -a "$LOG_DIR/$prefix.log") 2>&1 &
  PIDS+=($!)
}

cleanup() {
  echo ""
  echo "==> 收到退出信号, 正在停止 rag_online 进程..."
  for pid in "${PIDS[@]}"; do
    [ -n "${pid:-}" ] && kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  echo "==> 已全部退出 (日志见 $LOG_DIR/{QUERY,LOG,ESSYNC}.log)"
}
trap cleanup INT TERM

echo "==> 启动 consumer.py             [QUERY]  (日志: $LOG_DIR/QUERY.log)"
run_with_prefix QUERY   python -m rag_online.consumer
echo "==> 启动 logging_consumer.py     [LOG]    (日志: $LOG_DIR/LOG.log)"
run_with_prefix LOG     python -m rag_online.logging_consumer
echo "==> 启动 index_sync.incremental  [ESSYNC] (日志: $LOG_DIR/ESSYNC.log)"
run_with_prefix ESSYNC  python -m rag_online.index_sync.incremental

echo "==> 三个 rag_online 进程已启动(Ctrl+C 退出全部)"
wait
