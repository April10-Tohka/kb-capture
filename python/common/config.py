"""Phase 5 配置加载：读 deploy/.env，暴露 PG / Kafka / Gemini 配置。

路径推导：本文件位于 <root>/python/common/config.py，
parents[0]=common, parents[1]=python, parents[2]=kb-capture(项目根)。
.env 固定在 <root>/deploy/.env，与 Go 服务共用同一份。
"""
import os
from pathlib import Path

from dotenv import load_dotenv

_ROOT = Path(__file__).resolve().parents[2]
_ENV_PATH = _ROOT / "deploy" / ".env"
load_dotenv(_ENV_PATH)


def _get(name: str, default: str) -> str:
    return os.getenv(name, default)


POSTGRES_HOST = _get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = _get("POSTGRES_PORT", "5432")
POSTGRES_USER = _get("POSTGRES_USER", "kbuser")
POSTGRES_PASSWORD = _get("POSTGRES_PASSWORD", "kbpass")
POSTGRES_DB = _get("POSTGRES_DB", "kb_capture")
POSTGRES_SSLMODE = _get("POSTGRES_SSLMODE", "disable")

# Kafka：Python 是 WSL 宿主进程，走 EXTERNAL listener localhost:9093
# （与 go-service 一致；INTERNAL kafka:9092 仅供 docker 内 kafka-init 用）
KAFKA_BROKER = _get("KAFKA_BROKER", "localhost:9093")

GEMINI_API_KEY = _get("GEMINI_API_KEY", "")
GEMINI_MODEL = _get("GEMINI_MODEL", "gemini-2.5-flash")

# Phase 7 用：embedding 模型（与 GEMINI_API_KEY 共用）。gemini-embedding-001 默认 3072 维，
# 这里用 output_dimensionality 压到 1536，省 Qdrant 存储；集合维度按首条返回向量自适应创建。
EMBEDDING_MODEL = _get("EMBEDDING_MODEL", "gemini-embedding-001")
EMBEDDING_DIM = int(_get("EMBEDDING_DIM", "1536"))

# Phase 6 用：本地 Obsidian 仓库绝对路径
OBSIDIAN_DIR = _get("OBSIDIAN_DIR", "")

# Phase 6 用：飞书知识库主存储配置
LARK_APP_ID = _get("LARK_APP_ID", "")
LARK_APP_SECRET = _get("LARK_APP_SECRET", "")
LARK_WIKI_SPACE_ID = _get("LARK_WIKI_SPACE_ID", "")
LARK_WIKI_PARENT_NODE_TOKEN = _get("LARK_WIKI_PARENT_NODE_TOKEN", "")

# Phase 7 用：Qdrant 向量库（WSL 宿主进程走 localhost）
QDRANT_HOST = _get("QDRANT_HOST", "localhost")
QDRANT_PORT = int(_get("QDRANT_PORT", "6333"))

# Phase 8 用：检索 HTTP 服务监听端口（FastAPI）
RAG_API_PORT = int(_get("RAG_API_PORT", "8000"))

# Phase 9.5 超时配置（防止单条消息无超时挂死整条流 / 拖累并发）
HTTP_TIMEOUT = float(_get("HTTP_TIMEOUT", "30"))        # 网页抓取 httpx 超时(秒)
GEMINI_TIMEOUT = float(_get("GEMINI_TIMEOUT", "120"))   # Gemini 生成/embedding 超时(秒)
QDRANT_TIMEOUT = float(_get("QDRANT_TIMEOUT", "60"))    # Qdrant 操作超时(秒)
FEISHU_TIMEOUT_MS = int(_get("FEISHU_TIMEOUT_MS", "30000"))  # 飞书 OpenAPI 超时(毫秒)

# Phase 9.5 处理 Worker 并发与墙钟保护
WORKER_CONCURRENCY = int(_get("WORKER_CONCURRENCY", "4"))       # 并发处理线程数
WORKER_PROCESS_TIMEOUT = float(_get("WORKER_PROCESS_TIMEOUT", "180"))  # 单条处理墙钟上限(秒)


def pg_dsn() -> str:
    """拼 SQLAlchemy 连接串（psycopg 3 驱动）。"""
    return (
        f"postgresql+psycopg://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
        f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
        f"?sslmode={POSTGRES_SSLMODE}"
    )
