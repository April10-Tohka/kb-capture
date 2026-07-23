"""RAG 在线流水线编排：意图 Router → Hybrid 检索 → Cross-encoder 重排 → 答案生成。

对外只暴露 run(query) → {answer, citations}（意图仅内部使用，不进飞书 payload，
详见分支 6 决策：契约严格最小）。
"""
from rag.online.citations import build_citations, format_context
from rag.online.config import DEFAULT_TOP_K, RERANK_MODEL
from rag.online.generator import generate
from rag.online.prompts import build_system, build_user
from rag.online.retriever import HybridRerankRetriever
from rag.online.router import DEFAULT_INTENT, IntentRouter

EMPTY_ANSWER = "知识库里暂时没有相关内容，先去丢一篇相关链接吧～"


class RAGPipeline:
    def __init__(self, top_k: int = DEFAULT_TOP_K, rerank_model: str = RERANK_MODEL):
        self.router = IntentRouter()
        self.top_k = top_k
        self.retriever = HybridRerankRetriever(
            rerank_model=rerank_model, top_k=top_k, default_window=DEFAULT_INTENT.window
        )

    def run(self, query: str, top_k: int = None, chunk_types: list = None) -> dict:
        tk = top_k or self.top_k
        if tk != self.retriever.top_k:
            self.retriever.set_top_k(tk)

        intent = self.router.classify(query)
        hits = self.retriever.retrieve(
            query, candidate_window=intent.window, chunk_types=chunk_types
        )
        if not hits:
            return {"answer": EMPTY_ANSWER, "citations": []}

        context = format_context(hits)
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
