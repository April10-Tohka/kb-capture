#!/usr/bin/env bash
# 启动 RAG 离线管道(Python 侧, 见 docs/rag_offline_pipeline_qdrant.md + docs/temp.md):
#   - services/fetcher_service.py    [FETCHER]   消费 rag.url.ingest → 抓取 → rag.content.fetched
#   - services/extractor_service.py  [EXTRACT]   消费 rag.content.fetched → 提取 Markdown → rag.article.ready
#   - services/article_service.py    [ARTICLE]   消费 rag.article.ready → AI 知识整理 → 写 Article Asset → 分块 → rag.chunk.ready
#   - services/embedder_service.py   [EMBED]     消费 rag.chunk.ready → 向量化 → rag.url.completed
#   - dlq/retry_consumer.py          [DLQ]       消费 *.failed → 指数退避重投
# 每个进程输出自动加前缀(sed, 不改源码), 并 tee 到 .logs/<PREFIX>.log 便于排查。
# 用法(终端 3): bash ~/kb-capture/scripts/start_python.sh    前台运行, Ctrl+C 一次性退出全部。
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/../rag_pipeline"

if [ ! -d venv ]; then
  echo "!! venv 不存在, 请先在 rag_pipeline/ 下执行:"
  echo "   python -m venv venv && source venv/bin/activate && pip install -r requirements.txt"
  echo "   (playwright 还需: playwright install chromium)"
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
  echo "==> 收到退出信号, 正在停止 Python 进程..."
  for pid in "${PIDS[@]}"; do
    [ -n "${pid:-}" ] && kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  echo "==> 已全部退出 (日志见 $LOG_DIR/{FETCHER,EXTRACT,ARTICLE,EMBED,DLQ}.log)"
}
trap cleanup INT TERM

echo "==> 启动 fetcher_service.py  [FETCHER] (日志: $LOG_DIR/FETCHER.log)"
run_with_prefix FETCHER  python -m rag_pipeline.services.fetcher_service
echo "==> 启动 extractor_service.py [EXTRACT] (日志: $LOG_DIR/EXTRACT.log)"
run_with_prefix EXTRACT  python -m rag_pipeline.services.extractor_service
echo "==> 启动 article_service.py   [ARTICLE] (日志: $LOG_DIR/ARTICLE.log)"
run_with_prefix ARTICLE  python -m rag_pipeline.services.article_service
echo "==> 启动 embedder_service.py  [EMBED]   (日志: $LOG_DIR/EMBED.log)"
run_with_prefix EMBED    python -m rag_pipeline.services.embedder_service
echo "==> 启动 retry_consumer.py    [DLQ]     (日志: $LOG_DIR/DLQ.log)"
run_with_prefix DLQ      python -m rag_pipeline.dlq.retry_consumer

echo "==> 五个 Python 进程已启动(Ctrl+C 退出全部)"
wait
