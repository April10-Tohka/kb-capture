"""Cross-encoder 重排（在线检索链路的最后一步，单一职责）。

输入：查询文本 + hybrid_retriever 产出的候选 Document；输出：按相关性重排后的
top_k Document（交给 pipeline 转成命中结构）。用 langchain_community 的
FlagEmbeddingReranker（首次下载 ~600MB 的 bge-reranker-v2-m3）。

本模块只负责「重排」，含 Document → 命中字典（doc_to_hit）的转换边界；
不碰向量化（见 vectorize）与检索（见 hybrid_retriever）。
"""
from langchain_core.documents import Document

from rag.online.config import DEFAULT_TOP_K, RERANK_MODEL


class Reranker:
    def __init__(self, model: str = RERANK_MODEL, top_k: int = DEFAULT_TOP_K):
        self.model = model
        self.top_k = top_k
        self._reranker = self._build(model, top_k)

    @staticmethod
    def _build(model: str, top_n: int):
        from langchain_community.cross_encoders import FlagEmbeddingReranker

        return FlagEmbeddingReranker(model=model, top_n=top_n)

    def rerank(self, query: str, docs: list, top_k: int = None) -> list:
        """对候选 Document 做 Cross-encoder 重排，返回 top_k 个。

        top_k 变化时惰性重建重排器（top_n 跟随），避免每次调用都重建。
        """
        n = top_k or self.top_k
        if n != self.top_k or self._reranker is None:
            self.top_k = n
            self._reranker = self._build(self.model, n)
        if not docs:
            return []
        return self._reranker.compress_documents(docs, query)

    @staticmethod
    def doc_to_hit(doc: Document) -> dict:
        """Document（含 payload 元数据）→ 命中结构，供 citations / generator / pipeline 消费。"""
        md = doc.metadata
        return {
            "score": md.get("score"),
            "note_id": md.get("note_id"),
            "task_id": md.get("task_id"),
            "title": md.get("title"),
            "source_url": md.get("source_url"),
            "chunk_type": md.get("chunk_type"),
            "heading": md.get("heading", ""),
            "content": doc.page_content,
            "tags": md.get("tags", []),
        }
