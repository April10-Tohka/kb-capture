"""RAG 离线阶段配置（LangChain 重构版）。

复用 common.config 的 Qdrant / 模型基础配置，并补充离线处理专属参数：
- 集合名、稠密/稀疏向量名（与 online 对齐，Hybrid 检索必需）
- 稀疏向量模型、分块尺寸
"""
import os

from common.config import QDRANT_HOST, QDRANT_PORT, QDRANT_TIMEOUT

COLLECTION = "kb_notes"
# 稠密向量用 Qdrant 默认（未命名）向量，与 online 检索的 query= 默认一致
DENSE_VECTOR_NAME = ""
# 稀疏向量名（Hybrid 用）；旧库仅靠 backfill 补，offline 现在直接写
SPARSE_VECTOR_NAME = "text-sparse"

# 稀疏向量模型（fastembed splade；中文建议按需替换为多语言 splade）
SPARSE_MODEL = os.getenv("RAG_SPARSE_MODEL", "prithivida/Splade_PP_en_v1")

# 分块尺寸（中文笔记经验值：每块 ~800 字、重叠 80 字）
DEFAULT_CHUNK_SIZE = int(os.getenv("OFFLINE_CHUNK_SIZE", "800"))
DEFAULT_CHUNK_OVERLAP = int(os.getenv("OFFLINE_CHUNK_OVERLAP", "80"))
