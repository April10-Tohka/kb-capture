"""rag_pipeline 配置: 从环境变量加载(见 docs/rag_offline_pipeline_qdrant.md §0 / §5 + docs/temp.md)。

环境变量:
  PG_DSN              PostgreSQL 连接串(rag schema 所在库)
  KAFKA_BOOTSTRAP     Kafka broker
  GEMINI_API_KEY      Gemini API key(embedding + article AI 生成)
  ARTICLE_MODEL       AI 知识整理模型(默认 gemini-2.5-flash; 质量优先可切 pro)
  EMBEDDING_MODEL     embedding 模型名(默认 models/text-embedding-004)
  EMBEDDING_DIM       embedding 维度(默认 768, 须与 Qdrant collection 一致)
  QDRANT_COLLECTION   Qdrant collection 名(默认 tech_blog_kb)
  QDRANT_URL          Qdrant 服务地址(优先, 如 localhost:6333); 不设则用本地 path 模式
  QDRANT_PATH         Qdrant 本地持久化目录(默认 ./data/qdrant), 仅 QDRANT_URL 未设时生效
  RAW_DIR             原始 HTML 临时落盘区(默认 ./data/raw, fetcher 写, ArticleService 迁移走)
  LIBRARY_DIR         Article Asset 根目录(默认 ./data/library, 含 articles/{article_id}/)
  DLQ_MAX_RETRIES     DLQ 最大重试次数(默认 5)
  FETCH_TIMEOUT       单次抓取超时秒(默认 30)
  FETCH_MAX_RETRIES   抓取重试次数(默认 3, 仅 timeout/5xx/429 重试)
"""
from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Config:
    pg_dsn: str
    kafka_bootstrap: str
    gemini_api_key: str
    article_model: str
    embedding_model: str
    embedding_dim: int
    qdrant_collection: str
    qdrant_url: str | None        # 服务模式(优先)
    qdrant_path: str | None       # 本地 path 模式(QDRANT_URL 未设时用)
    raw_dir: str                  # fetcher 临时落盘区
    library_dir: str              # Article Asset 根目录
    dlq_max_retries: int
    fetch_timeout: float
    fetch_max_retries: int


def load() -> Config:
    qurl = os.getenv("QDRANT_URL") or None
    # 设计 §8 推荐 Qdrant 本地持久化(path=); 但 deploy/ compose 也起了 Qdrant 服务。
    # 优先用 QDRANT_URL(服务), 未设则回退本地 path(默认 ./data/qdrant)。
    qpath = None if qurl else os.getenv("QDRANT_PATH", "./data/qdrant")
    return Config(
        pg_dsn=os.getenv("PG_DSN", ""),
        kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        gemini_api_key=os.getenv("GEMINI_API_KEY", ""),
        article_model=os.getenv("ARTICLE_MODEL", "gemini-2.5-flash"),
        embedding_model=os.getenv("EMBEDDING_MODEL", "models/text-embedding-004"),
        embedding_dim=int(os.getenv("EMBEDDING_DIM", "768")),
        qdrant_collection=os.getenv("QDRANT_COLLECTION", "tech_blog_kb"),
        qdrant_url=qurl,
        qdrant_path=qpath,
        raw_dir=os.getenv("RAW_DIR", "./data/raw"),
        library_dir=os.getenv("LIBRARY_DIR", "./data/library"),
        dlq_max_retries=int(os.getenv("DLQ_MAX_RETRIES", "5")),
        fetch_timeout=float(os.getenv("FETCH_TIMEOUT", "30")),
        fetch_max_retries=int(os.getenv("FETCH_MAX_RETRIES", "3")),
    )
