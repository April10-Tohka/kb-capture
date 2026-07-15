"""Phase 8 检索核心：相似度检索 + 答案合成（RAG）。

- retrieve(query, top_k, chunk_types)：Qdrant 向量检索，返回带笔记标题/链接/标签的命中点。
- ask(query, top_k)：retrieve 后交给 Gemini 合成中文答案，并附引用（citations）。

PG 是权威源：命中点反查 notes 表补全 title/source_url/tags（带进程内缓存）。
Qdrant 是向量派生副本：检索只读它，不回写。

注意：本模块不导入 worker.stages.b_generate（其依赖在部分 Python 版本下 import 即崩），
答案合成用 google.genai 直接调用，与 b_generate 同一套 API。
"""
from sqlalchemy import text

from common.config import QDRANT_HOST, QDRANT_PORT, GEMINI_API_KEY, GEMINI_MODEL
from common.db import SessionLocal
from rag.embed import embed

COLLECTION = "kb_notes"

_qdrant = None
_title_cache: dict = {}


def _qc() -> "QdrantClient":
    global _qdrant
    if _qdrant is None:
        from qdrant_client import QdrantClient

        _qdrant = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)
    return _qdrant


def _note_brief(note_id):
    """反查 notes 表补全标题/链接/标签；结果进程内缓存，避免同次检索反复查库。"""
    if note_id in _title_cache:
        return _title_cache[note_id]
    row = None
    try:
        with SessionLocal() as s:
            r = s.execute(
                text("SELECT title, source_url, tags FROM notes WHERE id = :id"),
                {"id": note_id},
            ).first()
            if r:
                row = (r[0], r[1], r[2] or [])
    except Exception:
        row = None
    _title_cache[note_id] = row
    return row


def retrieve(query: str, top_k: int = 5, chunk_types: list | None = None) -> list:
    """相似度检索，返回命中列表（按 score 降序）。

    chunk_types: 限定分块类型（如 ["summary","qa"]），None 表示全部。
    每个命中含 score / note_id / task_id / title / source_url / chunk_type /
    heading / content / tags。
    """
    if not query or not query.strip():
        return []
    qvec = embed([query], task_type="RETRIEVAL_QUERY")[0]
    filt = None
    if chunk_types:
        from qdrant_client import models

        # 用多个 MatchValue 的 OR(should) 表达 "chunk_type IN chunk_types"
        filt = models.Filter(
            should=[
                models.FieldCondition(
                    key="chunk_type", match=models.MatchValue(value=t)
                )
                for t in chunk_types
            ]
        )
    qc = _qc()
    if hasattr(qc, "query_points"):
        # 新版推荐 API：直接传 Gemini 算好的原始向量 list，不触发 qdrant 的
        # fastembed 隐式推理（旧 query()/search() 已废弃/移除）。返回 QueryResponse.points
        resp = qc.query_points(
            COLLECTION,
            query=qvec,
            query_filter=filt,
            limit=top_k,
            with_payload=True,
        )
        hits = resp.points
    elif hasattr(qc, "query"):
        hits = qc.query(COLLECTION, qvec, limit=top_k, query_filter=filt, with_payload=True)
    else:
        hits = qc.search(COLLECTION, qvec, limit=top_k, query_filter=filt, with_payload=True)
    out = []
    for h in hits:
        pl = h.payload or {}
        note_id = pl.get("note_id")
        brief = _note_brief(note_id)
        if brief:
            title, source_url, tags = brief
        else:
            title, source_url, tags = (
                pl.get("title"),
                pl.get("source_url"),
                pl.get("tags", []),
            )
        out.append(
            {
                "score": round(h.score, 4),
                "note_id": note_id,
                "task_id": pl.get("task_id"),
                "title": title,
                "source_url": source_url,
                "chunk_type": pl.get("chunk_type"),
                "heading": pl.get("heading", ""),
                "content": pl.get("content", ""),
                "tags": tags,
            }
        )
    return out


_ANSWER_PROMPT = """你是个人知识库的问答助手。请仅基于下面提供的【检索到的资料】用中文回答用户问题。
要求：
1. 回答要准确、有条理，直接给出结论与要点，不要复述问题。
2. 在答案中恰当地用 [1]、[2]… 标注引用来源（对应资料编号）。
3. 如果资料不足以回答问题，明确说"资料中没有相关信息"，不要编造。
4. 不要在答案末尾罗列参考文献列表（引用已在正文中用编号标注）。

【检索到的资料】
{context}

【用户问题】
{query}

【回答】
"""


def _format_context(hits: list, max_chars: int = 900) -> str:
    lines = []
    for i, h in enumerate(hits, 1):
        title = h.get("title") or "(无标题)"
        heading = h.get("heading") or ""
        content = (h.get("content") or "").strip().replace("\n", " ")
        if len(content) > max_chars:
            content = content[:max_chars] + "…"
        head = f"[{i}] 《{title}》"
        if heading:
            head += f" - {heading}"
        lines.append(head + "\n" + content)
    return "\n\n".join(lines)


def _generate(prompt: str) -> str:
    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY 未配置，无法合成答案。")
    from google import genai

    client = genai.Client(api_key=GEMINI_API_KEY)
    resp = client.models.generate_content(model=GEMINI_MODEL, contents=prompt)
    return (resp.text or "").strip()


def ask(query: str, top_k: int = 5) -> dict:
    """检索 + Gemini 合成答案，返回 {answer, citations}。

    citations 与正文中的 [1][2] 编号一一对应，供前端/飞书展示可点击来源。
    """
    hits = retrieve(query, top_k=top_k)
    if not hits:
        return {"answer": "知识库里暂时没有相关内容，先去丢一篇相关链接吧～", "citations": []}
    context = _format_context(hits)
    prompt = _ANSWER_PROMPT.format(query=query, context=context)
    try:
        answer = _generate(prompt)
    except Exception as e:
        # 合成失败不影响检索结果：降级返回"检索到但无法总结"
        return {
            "answer": f"⚠️ 答案合成失败：{e}\n\n以下是最相关片段：\n"
            + "\n".join(f"[{i+1}] {h['title']}: {h['content'][:200]}" for i, h in enumerate(hits)),
            "citations": _citations(hits),
        }
    return {"answer": answer, "citations": _citations(hits)}


def _citations(hits: list) -> list:
    return [
        {
            "title": h.get("title"),
            "source_url": h.get("source_url"),
            "chunk_type": h.get("chunk_type"),
            "heading": h.get("heading", ""),
            "score": h.get("score"),
        }
        for h in hits
    ]
