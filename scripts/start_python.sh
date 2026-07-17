#!/usr/bin/env bash
# 激活 venv 并启动三个 Python 进程：
#   - api/server.py           检索 HTTP 服务（:8000）
#   - worker/feishu_router.py 飞书命令路由（消费 feishu.commands）
#   - worker/consumer.py      文章摄取（消费 article.tasks）
# 每个进程的输出自动加 [API]/[ROUTER]/[CONSUMER] 前缀（sed 实现，不改源码）。
# 用法（终端 3）：bash ~/kb-capture/scripts/start_python.sh
# 前台运行 + Ctrl+C 一次性退出全部三个进程。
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

PIDS=()

# 带前缀地启动一个 python 模块；记录其 PID 以便统一退出。
# 用进程替换 (> >(sed ...)) 让 python 本身成为作业，sed 仅做管道标签。
run_with_prefix() {
  local prefix="$1"; shift
  "$@" > >(sed "s/^/[$prefix] /") 2>&1 &
  PIDS+=($!)
}

cleanup() {
  echo ""
  echo "==> 收到退出信号，正在停止 Python 进程..."
  for pid in "${PIDS[@]}"; do
    [ -n "${pid:-}" ] && kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  echo "==> 已全部退出"
}
trap cleanup INT TERM

echo "==> 启动 api/server.py           [API]"
run_with_prefix API python api/server.py
echo "==> 启动 worker/feishu_router.py [ROUTER]"
run_with_prefix ROUTER python worker/feishu_router.py
echo "==> 启动 worker/consumer.py      [CONSUMER]"
run_with_prefix CONSUMER python worker/consumer.py

echo "==> 三个 Python 进程已启动（Ctrl+C 退出全部）"
wait
