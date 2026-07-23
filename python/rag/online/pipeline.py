"""RAG 在线流水线编排：显式串联各单一职责模块。

每个 part 都是独立模块，pipeline 只做「编排」，不侵入其内部逻辑（低耦合、高内聚）：

  router          ① 意图分类（A/B/C）→ 决定人设 + 候选窗口
  vectorize       ② 查询向量化 → dense + sparse（QueryVectors）
  hybrid_retriever③ Hybrid 融合检索 → 候选 Document（重排前）
  reranker        ④ Cross-encoder 重排 → 最终 top_k Document
  citations       ⑤ 拼上下文 + 构造引用列表
  generator       ⑥ 答案生成（按人设；失败降级）

对外只暴露 run(query) → {answer, citations}（意图仅内部使用，不进飞书 payload，
详见分支 6 决策：契约严格最小）。
"""
from rag.online.citations import build_citations, format_context
from rag.online.config import DEFAULT_TOP_K, RERANK_MODEL
from rag.online.generator import generate
from rag.online.hybrid_retriever import hybrid_retrieve
from rag.online.prompts import build_system, build_user
from rag.online.reranker import Reranker
from rag.online.router import IntentRouter
from rag.online.vectorize import vectorize_query

EMPTY_ANSWER = "知识库里暂时没有相关内容，先去丢一篇相关链接吧～"


class RAGPipeline:
    def __init__(self, top_k: int = DEFAULT_TOP_K, rerank_model: str = RERANK_MODEL):
        # 各模块各自构造，pipeline 仅持有编排所需的引用
        self.router = IntentRouter()
        self.reranker = Reranker(model=rerank_model, top_k=top_k)
        self.top_k = top_k

    def run(self, query: str, top_k: int = None, chunk_types: list = None) -> dict:
        tk = top_k or self.top_k

        # ① 意图 Router：分类 → 人设 + 候选窗口
        intent = self.router.classify(query)

        # ② 向量化：查询 → dense + sparse
        vectors = vectorize_query(query)

        # ③ Hybrid 检索：融合取候选（重排前）
        candidates = hybrid_retrieve(
            vectors, candidate_window=intent.window, chunk_types=chunk_types
        )

        # ④ 重排：Cross-encoder 产出最终 top_k
        ranked_docs = self.reranker.rerank(query, candidates, top_k=tk)

        # ⑤ Document → 命中结构（供 citations / generator 消费）
        hits = [self.reranker.doc_to_hit(d) for d in ranked_docs]
        if not hits:
            return {"answer": EMPTY_ANSWER, "citations": []}

        # ⑥ 拼上下文 + 构造引用
        context = format_context(hits)

        # ⑦ 生成答案（按意图人设）
        system = build_system(intent.name)
        user = build_user(context, query)
        try:
            answer = generate(system, user)
        except Exception as e:
            answer = _degraded(hits, e)

        return {"answer": answer, "citations": build_citations(hits)}


def _degraded(hits, e: Exception) -> str:
    """生成失败不影响检索结果：降级返回"检索到但无法总结" + 片段。"""
    return (
        f"⚠️ 答案合成失败：{e}\n\n以下是最相关片段：\n"
        + "\n".join(
            f"[{i+1}] {h['title']}: {h['content'][:200]}" for i, h in enumerate(hits)
        )
    )
