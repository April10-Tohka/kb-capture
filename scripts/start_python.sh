#!/usr/bin/env bash
# 激活 venv 并启动 Python 进程：
#   - api/server.py            检索 HTTP 服务（:8000）                 [API]
#   - worker/feishu_router.py  飞书命令路由（消费 feishu.commands）    [ROUTER]
#   - worker/consumer.py       搬运工：article.tasks → article.tasks.process（极速转发） [PORTER]
#   - worker/worker_process.py 处理 Worker：并发消费 article.tasks.process（含重试/DLQ）[WORKER]
#   - worker/worker_retry.py   延迟重试层：article.tasks.retry 的时间戳退避循环      [RETRY]
#   - worker/worker_sync.py    同步补偿消费者：消费 article.sync 重推飞书/Obsidian      [SYNC]
# 每个进程输出自动加前缀（sed 实现，不改源码），并 tee 到 .logs/<PREFIX>.log 便于排查。
# 用法（终端 3）：bash ~/kb-capture/scripts/start_python.sh
# 前台运行 + Ctrl+C 一次性退出全部进程。
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/../python"

if [ ! -d venv ]; then
  echo "!! venv 不存在，请先执行："
  echo "   python -m venv venv && source venv/bin/activate && pip install -r requirements.txt"
  exit 1
fi
# shellcheck disable=SC1091
source venv/bin/activate

# 日志目录（与脚本同级的 .logs）
LOG_DIR="$SCRIPT_DIR/.logs"
mkdir -p "$LOG_DIR"

PIDS=()

# 带前缀地启动一个 python 模块；记录其 PID 以便统一退出。
# - PYTHONUNBUFFERED=1：python 不缓冲 stdout/stderr（print 即时可见）
# - sed -u：GNU sed 行缓冲，横幅/崩溃 traceback 即时刷出（去掉块缓冲盲点）
# - tee -a：同时写日志文件，崩溃信息即便终端异常也可 cat 复查
# 用 > >(sed | tee) 形式：进程替换作为重定向目标，$! 正确捕获 python PID（而非 tee）。
run_with_prefix() {
  local prefix="$1"; shift
  PYTHONUNBUFFERED=1 "$@" > >(sed -u "s/^/[$prefix] /" | tee -a "$LOG_DIR/$prefix.log") 2>&1 &
  PIDS+=($!)
}

cleanup() {
  echo ""
  echo "==> 收到退出信号，正在停止 Python 进程..."
  for pid in "${PIDS[@]}"; do
    [ -n "${pid:-}" ] && kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  echo "==> 已全部退出（日志见 $LOG_DIR/{API,ROUTER,PORTER,WORKER,RETRY,SYNC}.log）"
}
trap cleanup INT TERM

echo "==> 启动 api/server.py             [API]    (日志: $LOG_DIR/API.log)"
run_with_prefix API python api/server.py
echo "==> 启动 worker/feishu_router.py   [ROUTER] (日志: $LOG_DIR/ROUTER.log)"
run_with_prefix ROUTER python worker/feishu_router.py
echo "==> 启动 worker/consumer.py(搬运工) [PORTER] (日志: $LOG_DIR/PORTER.log)"
run_with_prefix PORTER python worker/consumer.py
echo "==> 启动 worker/worker_process.py  [WORKER] (日志: $LOG_DIR/WORKER.log)"
run_with_prefix WORKER python worker/worker_process.py
echo "==> 启动 worker/worker_retry.py    [RETRY]  (日志: $LOG_DIR/RETRY.log)"
run_with_prefix RETRY python worker/worker_retry.py
echo "==> 启动 worker/worker_sync.py     [SYNC]  (日志: $LOG_DIR/SYNC.log)"
run_with_prefix SYNC python worker/worker_sync.py

echo "==> 六个 Python 进程已启动（Ctrl+C 退出全部）"
wait
