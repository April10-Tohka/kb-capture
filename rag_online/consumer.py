"""主问答消费者: 消费 rag.query.request → 编排全流程 → produce rag.query.response + rag.query.log(见 docs/rag_online_pipeline.md §1/§2)。

编排: 意图识别 → (retrieval_qa: hybrid检索→RRF→rerank→上下文→生成→引用) / (其他: 兜底生成) → produce response + log。
并发检索用 asyncio.gather + to_thread 包装同步 Qdrant/ES 客户端。
"""
from __future__ import annotations

import asyncio
import logging
import time
import uuid

from .config import Config
from .generation.citation import map_citations
from .generation.generator import Generator
from .intent.classifier import IntentClassifier
from .kafka_io.consumer_base import BaseConsumer
from .kafka_io.producer import Producer
from .kafka_io.topics import RAG_QUERY_LOG, RAG_QUERY_REQUEST, RAG_QUERY_RESPONSE
from .retrieval.context_builder import build_context
from .retrieval.fusion import fuse_and_rank
from .retrieval.rerank import Reranker
from .retrieval.vector_search import VectorSearch

logger = logging.getLogger(__name__)


class QueryConsumer(BaseConsumer):
    def __init__(
        self, cfg: Config, classifier: IntentClassifier,
        vector_search: VectorSearch, keyword_search, reranker: Reranker,
        generator: Generator, producer: Producer,
    ):
        super().__init__(RAG_QUERY_REQUEST, "rag-online-query", cfg.kafka_bootstrap)
        self.cfg = cfg
        self.classifier = classifier
        self.vector_search = vector_search
        self.keyword_search = keyword_search
        self.reranker = reranker
        self.generator = generator
        self.producer = producer

    def handle(self, value: dict, key: str) -> None:
        message_id = value.get("message_id", key or "")
        chat_id = value.get("chat_id", "")
        question = value.get("question", "")
        t0 = time.time()

        # 1) 意图识别
        analysis = self.classifier.classify(question)

        # 2) 分支处理
        retrieved_ids: list[str] = []
        reranked_ids: list[str] = []
        if analysis.intent == "retrieval_qa":
            answer, citations, retrieved_ids, reranked_ids, status = self._retrieval_flow(analysis)
        elif analysis.intent == "clarification_needed":
            answer = analysis.clarification_prompt or "请补充更具体的问题。"
            citations, status = [], "answered"
        else:  # chitchat / out_of_scope
            answer = self.generator.generate_without_context(question)
            citations, status = [], "answered"

        latency_ms = int((time.time() - t0) * 1000)

        # 3) produce response
        self.producer.send(RAG_QUERY_RESPONSE, key=message_id, value={
            "message_id": message_id, "status": status, "answer": answer,
            "citations": citations, "intent": analysis.intent, "latency_ms": latency_ms,
        })

        # 4) produce query log (fire-and-forget)
        self.producer.send(RAG_QUERY_LOG, key=message_id, value={
            "id": str(uuid.uuid4()), "message_id": message_id, "chat_id": chat_id,
            "raw_query": question, "rewritten_query": analysis.rewritten_query,
            "intent": analysis.intent, "retrieved_point_ids": retrieved_ids,
            "reranked_point_ids": reranked_ids, "answer": answer, "status": status,
            "latency_ms": latency_ms,
        })
        logger.info("query handled", extra={"message_id": message_id, "intent": analysis.intent, "latency_ms": latency_ms})

    def _retrieval_flow(self, analysis) -> tuple[str, list, list[str], list[str], str]:
        """hybrid 检索 → rerank → 上下文 → 生成 → 引用。"""
        # 并发 hybrid 检索(asyncio.gather + to_thread 包装同步客户端)
        vector_hits, keyword_hits = asyncio.run(self._async_search(
            analysis.rewritten_query, analysis.filters,
        ))

        # RRF 融合
        candidate_ids = fuse_and_rank(
            [[h["point_id"] for h in vector_hits], [h["point_id"] for h in keyword_hits]],
            k=self.cfg.rrf_k, top=30,
        )
        candidates = self._merge_candidates(vector_hits, keyword_hits, candidate_ids)
        retrieved_ids = [c["point_id"] for c in candidates]

        # rerank
        top_chunks = self.reranker.rerank(analysis.rewritten_query, candidates)
        reranked_ids = [c["point_id"] for c in top_chunks]

        # 无命中 → 兜底
        if not top_chunks:
            return "知识库中未找到相关内容。", [], retrieved_ids, reranked_ids, "no_result"

        # 上下文组装 + 生成 + 引用
        context, cited = build_context(top_chunks, self.cfg.context_token_budget)
        answer = self.generator.generate(analysis.rewritten_query, context)
        citations = map_citations(answer, cited)
        return answer, citations, retrieved_ids, reranked_ids, "answered"

    async def _async_search(self, query: str, filters):
        """并发向量 + 关键词检索(to_thread 包装同步客户端)。"""
        v, k = await asyncio.gather(
            asyncio.to_thread(self.vector_search.search, query, filters),
            asyncio.to_thread(self.keyword_search.search, query, filters),
        )
        return v, k

    @staticmethod
    def _merge_candidates(vector_hits, keyword_hits, candidate_ids) -> list[dict]:
        """按 RRF 融合后的 point_id 顺序, 从两路结果去重合并取 chunk 全文。"""
        by_id: dict[str, dict] = {}
        for h in vector_hits + keyword_hits:
            pid = h["point_id"]
            if pid not in by_id:
                by_id[pid] = h
        return [by_id[pid] for pid in candidate_ids if pid in by_id]


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [query] %(message)s")
    from . import config as _config
    from .embeddings import QueryEmbedder
    from .index_sync.es_client import ESClient
    from .qdrant_client import QdrantReader
    from .retrieval.keyword_search import KeywordSearch
    from .retrieval.rerank import Reranker

    cfg = _config.load()
    embedder = QueryEmbedder(cfg.gemini_api_key, cfg.embedding_model)
    qreader = QdrantReader(cfg.qdrant_collection, cfg.qdrant_url, cfg.qdrant_path)
    es = ESClient(cfg.es_host, cfg.es_index)

    consumer = QueryConsumer(
        cfg=cfg,
        classifier=IntentClassifier(cfg.gemini_api_key, cfg.intent_model),
        vector_search=VectorSearch(embedder, qreader, cfg.vector_limit),
        keyword_search=KeywordSearch(es, cfg.es_index, cfg.keyword_limit),
        reranker=Reranker(threshold=cfg.rerank_threshold, top_n=cfg.top_n),
        generator=Generator(cfg.gemini_api_key, cfg.gen_model),
        producer=Producer(cfg.kafka_bootstrap),
    )
    try:
        consumer.run()
    finally:
        consumer.close()
        consumer.producer.close()


if __name__ == "__main__":
    main()
