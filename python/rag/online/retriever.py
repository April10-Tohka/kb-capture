"""Hybrid 检索 + Cross-encoder 重排（LangChain FlagEmbeddingReranker）。

流程：
  查询向量化(dense+sparse) → Qdrant Hybrid 融合取候选 → bge-reranker-v2-m3 重排 → top_k

- 稠密/稀疏向量化见 embeddings.py；融合见 vectorstore.hybrid_search（RRF）。
- 重排用 langchain_community 的 FlagEmbeddingReranker（首次会下载 ~600MB 模型）。
- 候选窗口（重排前池子）由意图 Router 决定；最终 top_k 由 pipeline 决定。
"""
from langchain_core.documents import Document

from rag.online.config import RERANK_MODEL
from rag.online.embeddings import embed_query_dense, embed_sparse_query
from rag.online.vectorstore import hybrid_search


class HybridRerankRetriever:
    def __init__(self, rerank_model: str = RERANK_MODEL, top_k: int = 5, default_window: int = 20):
        self.rerank_model = rerank_model
        self.top_k = top_k
        self.default_window = default_window
        self._reranker = self._make_reranker(rerank_model, top_k)

    @staticmethod
    def _make_reranker(model: str, top_n: int):
        from langchain_community.cross_encoders import FlagEmbeddingReranker

        return FlagEmbeddingReranker(model=model, top_n=top_n)

    def set_top_k(self, top_k: int) -> None:
        """top_k 变化时重建重排器（top_n 跟随）。"""
        if top_k == self.top_k:
            return
        self.top_k = top_k
        self._reranker = self._make_reranker(self.rerank_model, top_k)

    def retrieve(self, query: str, candidate_window: int = None, chunk_types: list = None):
        window = candidate_window or self.default_window
        qd = embed_query_dense(query)
        try:
            qs = embed_sparse_query(query)
        except Exception as e:
            print(f"⚠️ 稀疏向量化失败，仅用稠密: {e}")
            qs = None

        fused = hybrid_search(qd, qs, window, chunk_types=chunk_types)

        docs = []
        for p in fused:
            pl = p.payload or {}
            md = dict(pl)
            md["score"] = getattr(p, "score", None)
            docs.append(Document(page_content=pl.get("content", ""), metadata=md))

        if not docs:
            return []
        reranked = self._reranker.compress_documents(docs, query)
        return [self._to_hit(d) for d in reranked]

    @staticmethod
    def _to_hit(doc: Document) -> dict:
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
