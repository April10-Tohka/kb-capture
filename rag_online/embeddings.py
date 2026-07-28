"""Gemini query embedding(见 docs/rag_online_pipeline.md §4.1)。

在线侧独立实现, 不复用离线 rag_pipeline/core/embedding.py。
关键: 查询侧 task_type="RETRIEVAL_QUERY"(离线写入用 RETRIEVAL_DOCUMENT), 两者不一致会明显降低召回。
懒导入 langchain_google_genai。
"""
from __future__ import annotations

import logging
from typing import Optional

logger = logging.getLogger(__name__)


class QueryEmbedder:
    def __init__(self, api_key: str, model: str = "models/text-embedding-004"):
        if not api_key:
            raise ValueError("GEMINI_API_KEY 未配置")
        self._api_key = api_key
        self._model = model
        self._embeddings = None

    def _ensure(self):
        if self._embeddings is None:
            from langchain_google_genai import GoogleGenerativeAIEmbeddings

            self._embeddings = GoogleGenerativeAIEmbeddings(
                model=self._model, google_api_key=self._api_key, task_type="RETRIEVAL_QUERY",
            )
            logger.info("query embedder ready", extra={"model": self._model})
        return self._embeddings

    def embed_query(self, text: str) -> list[float]:
        emb = self._ensure()
        return list(emb.embed_query(text))
