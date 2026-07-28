"""RRF(Reciprocal Rank Fusion) 结果融合(见 docs/rag_online_pipeline.md §4.4)。

纯函数, 无第三方依赖, 便于单测。向量分数(cosine)与 BM25 分数量纲不同,
不做加权求和, 用排名倒数融合——业界验证效果稳定且无需调超参。
"""
from __future__ import annotations

from typing import Iterable


def reciprocal_rank_fusion(result_lists: Iterable[Iterable[str]], k: int = 60) -> dict[str, float]:
    """对多路检索结果(每路是 point_id 有序列表, 按相关性降序)做 RRF 融合。

    Args:
        result_lists: 每路检索器返回的 point_id 有序列表(按相关性降序)
        k: RRF 常数(默认 60), 平衡头部与尾部排名的权重

    Returns:
        {point_id: fused_score}, 分数越高越相关
    """
    scores: dict[str, float] = {}
    for result_list in result_lists:
        for rank, point_id in enumerate(result_list, start=1):
            scores[point_id] = scores.get(point_id, 0.0) + 1.0 / (k + rank)
    return scores


def fuse_and_rank(result_lists: list[list[str]], k: int = 60, top: int = 30) -> list[str]:
    """RRF 融合后取 top-N point_id(按融合分数降序)。"""
    scores = reciprocal_rank_fusion(result_lists, k)
    return sorted(scores, key=scores.get, reverse=True)[:top]
