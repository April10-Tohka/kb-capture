"""Rerank 交叉编码器精排(见 docs/rag_online_pipeline.md §5)。

bge-reranker-v2-m3 进程常驻内存加载一次, 中英混合适配技术博客。
低于 RERANK_THRESHOLD 的候选不进上下文(避免"矮子里拔将军"导致幻觉)。
懒导入 FlagEmbedding。
"""
from __future__ import annotations

import logging
from typing import Optional

logger = logging.getLogger(__name__)


class Reranker:
    def __init__(self, model_name: str = "BAAI/bge-reranker-v2-m3", threshold: float = 0.3, top_n: int = 6):
        self._model_name = model_name
        self._threshold = threshold
        self._top_n = top_n
        self._reranker = None

    def _ensure(self):
        if self._reranker is None:
            from FlagEmbedding import FlagReranker

            self._reranker = FlagReranker(self._model_name, use_fp16=True)
            logger.info("reranker loaded", extra={"model": self._model_name})
        return self._reranker

    def rerank(self, query: str, candidates: list[dict]) -> list[dict]:
        """对 (query, candidate.text) 联合编码打分, 返回 threshold 过滤后的 top_n。

        Args:
            candidates: 融合后的 chunk 列表, 每个含 text
        Returns:
            按 rerank 分数降序的 top_n chunks(分数 >= threshold), 每个追加 rerank_score 字段
        """
        if not candidates:
            return []
        rr = self._ensure()
        pairs = [(query, c.get("text", "")) for c in candidates]
        scores = rr.compute_score(pairs, normalize=True)
        if isinstance(scores, float):  # 单条时 compute_score 返回标量
            scores = [scores]
        scored = sorted(zip(candidates, scores), key=lambda x: x[1], reverse=True)
        top = [
            {**c, "rerank_score": float(s)}
            for c, s in scored
            if float(s) >= self._threshold
        ][: self._top_n]
        logger.debug("rerank done", extra={"candidates": len(candidates), "kept": len(top)})
        return top
