"""Embedding(见 docs §5.3): langchain-google-genai + Gemini。

不使用 LangChain 的 VectorStore 抽象(保留对 point_id/payload 的完全控制);
embed_texts 仅返回向量, 由 qdrant_store 直接 upsert。懒导入。
"""
from __future__ import annotations

import logging
from typing import Optional

logger = logging.getLogger(__name__)


class GeminiEmbedder:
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
                model=self._model, google_api_key=self._api_key, task_type="RETRIEVAL_DOCUMENT",
            )
        return self._embeddings

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        """批量 embedding。Gemini 限流时调用方应捕获异常并产 rag.embed.failed。"""
        emb = self._ensure()
        vectors = emb.embed_documents(texts)
        return [list(v) for v in vectors]
