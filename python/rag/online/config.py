"""RAG 在线阶段配置（LangChain 模块化重写）。

复用 common.config 的 Qdrant 基础配置，并补充在线检索专属参数：
- 集合名、稠密/稀疏向量名
- 重排模型、稀疏向量模型、默认 top_k / 候选窗口
"""
import os

from common.config import QDRANT_HOST, QDRANT_PORT, QDRANT_TIMEOUT

COLLECTION = "kb_notes"
DENSE_VECTOR_NAME = ""                # Qdrant 默认（未命名）稠密向量
SPARSE_VECTOR_NAME = "text-sparse"    # 稀疏向量名（Hybrid 用，由 backfill 脚本补加配置）

# Cross-encoder 重排模型（多语言，中文友好）
RERANK_MODEL = os.getenv("RAG_RERANK_MODEL", "BAAI/bge-reranker-v2-m3")
# 稀疏向量模型（fastembed splade；中文建议按需替换为多语言 splade）
SPARSE_MODEL = os.getenv("RAG_SPARSE_MODEL", "prithivida/Splade_PP_en_v1")

DEFAULT_TOP_K = int(os.getenv("RAG_TOP_K", "5"))
