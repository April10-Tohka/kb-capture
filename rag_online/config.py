"""rag_online 配置: 从环境变量加载(见 docs/rag_online_pipeline.md §0/§10)。

环境变量:
  PG_DSN              PostgreSQL 连接串(rag.query_log 所在库)
  KAFKA_BOOTSTRAP     Kafka broker
  GEMINI_API_KEY      Gemini API key(意图识别 Flash + 生成 Pro + query embedding)
  INTENT_MODEL        意图识别模型(默认 gemini-2.5-flash)
  GEN_MODEL           答案生成模型(默认 gemini-2.5-pro)
  EMBEDDING_MODEL     query embedding 模型(默认 models/text-embedding-004, 与离线一致)
  QDRANT_URL          Qdrant 服务地址(优先, 如 localhost:6333); 不设则用本地 path 模式
  QDRANT_PATH         Qdrant 本地持久化目录(默认 ./data/qdrant), 仅 QDRANT_URL 未设时生效
  QDRANT_COLLECTION   Qdrant collection 名(默认 tech_blog_kb, 与离线一致)
  ES_HOST             Elasticsearch 地址(如 http://localhost:9200)
  ES_INDEX            ES index 名(默认 tech_blog_kb, 与 Qdrant 同名便于对应)
  RERANK_THRESHOLD    rerank 分数绝对阈值(默认 0.3)
  TOP_N               进入上下文的 chunk 数(默认 6)
  VECTOR_LIMIT        向量召回数(默认 20)
  KEYWORD_LIMIT       关键词召回数(默认 20)
  RRF_K               RRF 融合常数(默认 60)
  CONTEXT_TOKEN_BUDGET 上下文 token 预算(默认 4000)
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
    intent_model: str
    gen_model: str
    embedding_model: str
    qdrant_collection: str
    qdrant_url: str | None
    qdrant_path: str | None
    es_host: str
    es_index: str
    rerank_threshold: float
    top_n: int
    vector_limit: int
    keyword_limit: int
    rrf_k: int
    context_token_budget: int


def load() -> Config:
    qurl = os.getenv("QDRANT_URL") or None
    qpath = None if qurl else os.getenv("QDRANT_PATH", "./data/qdrant")
    return Config(
        pg_dsn=os.getenv("PG_DSN", ""),
        kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        gemini_api_key=os.getenv("GEMINI_API_KEY", ""),
        intent_model=os.getenv("INTENT_MODEL", "gemini-2.5-flash"),
        gen_model=os.getenv("GEN_MODEL", "gemini-2.5-pro"),
        embedding_model=os.getenv("EMBEDDING_MODEL", "models/text-embedding-004"),
        qdrant_collection=os.getenv("QDRANT_COLLECTION", "tech_blog_kb"),
        qdrant_url=qurl,
        qdrant_path=qpath,
        es_host=os.getenv("ES_HOST", "http://localhost:9200"),
        es_index=os.getenv("ES_INDEX", "tech_blog_kb"),
        rerank_threshold=float(os.getenv("RERANK_THRESHOLD", "0.3")),
        top_n=int(os.getenv("TOP_N", "6")),
        vector_limit=int(os.getenv("VECTOR_LIMIT", "20")),
        keyword_limit=int(os.getenv("KEYWORD_LIMIT", "20")),
        rrf_k=int(os.getenv("RRF_K", "60")),
        context_token_budget=int(os.getenv("CONTEXT_TOKEN_BUDGET", "4000")),
    )
