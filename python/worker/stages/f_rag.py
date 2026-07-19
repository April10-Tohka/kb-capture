"""Stage F — RAG 切片 + Qdrant 向量化（Phase 7 派生输出）。

把一篇笔记（notes 表）的 markdown / qa_jsonb / ai_summary 切成若干分块，
用 Gemini embedding 向量化，写入 Qdrant 集合 `kb_notes`，并把分块元数据落 `chunks` 表，
最后置 `notes.rag_status='success'`。

幂等策略：
- 每个分块用确定性 point id = uuid5(note_id, chunk_index)，重跑同 id 覆盖旧向量；
- 上传前按 payload.note_id 过滤删除该笔记的旧点，避免分块数减少时残留孤儿点；
- chunks 表整篇 DELETE 后 INSERT（qdrant_id 唯一索引兜底并发）。
因此无论首次跑还是 backfill/retry，都不产生重复或孤儿分块。

PG 仍是权威源；Qdrant 是向量派生副本。本阶段失败只置 rag_status='failed'，
不影响已落库的笔记与 task=done。
"""
import re
import uuid

from qdrant_client import QdrantClient, models

from common.config import (
    GEMINI_API_KEY,
    EMBEDDING_MODEL,
    EMBEDDING_DIM,
    QDRANT_HOST,
    QDRANT_PORT,
    GEMINI_TIMEOUT,
    QDRANT_TIMEOUT,
)
from common.db import SessionLocal
from common.repo_notes import get_note_for_rag, replace_chunks, set_rag_status

COLLECTION = "kb_notes"
# 确定性命名空间：同一 (note_id, chunk_index) → 同一 point id（幂等关键）
_NS = uuid.uuid5(uuid.NAMESPACE_URL, "kb-capture-chunk")

_client = None  # Gemini client（懒加载）
_qdrant = None  # Qdrant client（懒加载）


# ============================ 懒加载客户端 ============================
def _gemini():
    global _client
    if _client is None:
        if not GEMINI_API_KEY:
            raise RuntimeError("GEMINI_API_KEY 未配置，无法生成 embedding。")
        from google import genai
        from google.genai import types

        _client = genai.Client(
            api_key=GEMINI_API_KEY, http_options=types.HttpOptions(timeout=GEMINI_TIMEOUT)
        )
    return _client


def _qdrant_client() -> QdrantClient:
    global _qdrant
    if _qdrant is None:
        _qdrant = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT, timeout=QDRANT_TIMEOUT)
    return _qdrant


# ============================ 切片 ============================
_HEADING_RE = re.compile(r"^#{1,6}\s+(.*?)\s*$", re.MULTILINE)


def _split_markdown(md: str):
    """按 #~###### 标题切分（含顶级 # 标题），返回 [(heading, body), ...]。

    无标题时退化为整篇一个分块。标题也会进入分块正文，增强检索上下文。
    """
    lines = md.splitlines()
    sections, cur_heading, cur_body = [], "", []
    for line in lines:
        m = _HEADING_RE.match(line)
        if m:
            if cur_heading or cur_body:
                sections.append((cur_heading, "\n".join(cur_body).strip()))
            cur_heading = m.group(1).strip()
            cur_body = []
        else:
            cur_body.append(line)
    if cur_heading or cur_body:
        sections.append((cur_heading, "\n".join(cur_body).strip()))
    if not sections:
        return [("", md.strip())]
    return sections


def _build_chunks(note: dict) -> list:
    """从笔记原料构造分块列表，每个分块含 chunk_index/type/heading/content/embed_text。"""
    chunks = []
    idx = 0

    # 1) 摘要分块
    ai_summary = (note.get("ai_summary") or "").strip()
    if ai_summary:
        chunks.append({
            "chunk_index": idx,
            "chunk_type": "summary",
            "heading": "摘要",
            "content": ai_summary,
            "embed_text": f"{note.get('title', '')}\n摘要: {ai_summary}",
        })
        idx += 1

    # 2) 正文分块（按标题切）
    for heading, body in _split_markdown(note.get("markdown", "") or ""):
        text = (heading + "\n" + body).strip() if heading else body.strip()
        if len(text) < 20:  # 跳过过短碎片（如只有标题无内容）
            continue
        chunks.append({
            "chunk_index": idx,
            "chunk_type": "section",
            "heading": heading,
            "content": text,
            "embed_text": f"{note.get('title', '')}\n{text}",
        })
        idx += 1

    # 3) 问答分块（qa_jsonb 拆出）
    for qa in note.get("qa", []) or []:
        q = (qa.get("q") or "").strip()
        a = (qa.get("a") or "").strip()
        if not (q or a):
            continue
        text = f"问：{q}\n答：{a}"
        chunks.append({
            "chunk_index": idx,
            "chunk_type": "qa",
            "heading": "问答",
            "content": text,
            "embed_text": text,
        })
        idx += 1

    return chunks


# ============================ embedding ============================
def _embed(texts: list) -> list:
    """批量生成 embedding，返回 [vector(float list), ...]。"""
    client = _gemini()
    from google.genai import types

    resp = client.models.embed_content(
        model=EMBEDDING_MODEL,
        contents=texts,
        config=types.EmbedContentConfig(
            task_type="RETRIEVAL_DOCUMENT",
            output_dimensionality=EMBEDDING_DIM,
        ),
    )
    return [e.values for e in resp.embeddings]


# ============================ Qdrant 写入 ============================
def _ensure_collection(dim: int) -> None:
    qc = _qdrant_client()
    if qc.collection_exists(COLLECTION):
        cur = qc.get_collection(COLLECTION).config.params.vectors.size
        if cur != dim:
            qc.delete_collection(COLLECTION)
            qc.create_collection(
                COLLECTION,
                vectors_config=models.VectorParams(
                    size=dim, distance=models.Distance.COSINE
                ),
            )
    else:
        qc.create_collection(
            COLLECTION,
            vectors_config=models.VectorParams(
                size=dim, distance=models.Distance.COSINE
            ),
        )


def _upsert_qdrant(note: dict, chunks: list, dim: int) -> None:
    qc = _qdrant_client()
    _ensure_collection(dim)

    note_id = str(note["id"])
    task_id = str(note["task_id"])

    # 删旧点（按 note_id 过滤），避免分块数减少时残留孤儿。
    # 用 delete(..., Filter) 而非 delete_points（后者是较新版本别名，delete 跨版本兼容）。
    qc.delete(
        COLLECTION,
        models.Filter(
            must=[
                models.FieldCondition(
                    key="note_id", match=models.MatchValue(value=note_id)
                )
            ]
        ),
    )

    points = [
        models.PointStruct(
            id=c["qdrant_id"],
            vector=c["vector"],
            payload={
                "note_id": note_id,
                "task_id": task_id,
                "title": note.get("title"),
                "source_url": note.get("source_url"),
                "chunk_type": c["chunk_type"],
                "heading": c.get("heading", ""),
                "content": c["content"],
                "tags": note.get("tags") or [],
            },
        )
        for c in chunks
    ]
    qc.upsert(COLLECTION, points)


# ============================ 入口 ============================
def build_and_index(task_id) -> None:
    """对一篇笔记做切片 + 向量化 + 落库，并置 rag_status。失败抛异常由调用方兜底。"""
    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY 未配置，无法生成 embedding。")

    with SessionLocal() as session:
        note = get_note_for_rag(session, task_id)
        if note is None:
            raise RuntimeError("notes 不存在，无法做 RAG 向量化。")
        note_id = note["id"]

        chunks = _build_chunks(note)
        if not chunks:
            # 无内容可切（极端情况），直接标记成功，不写向量。
            set_rag_status(session, task_id, "success")
            session.commit()
            print(f"⚠️ 笔记无内容可切片 task({task_id})，跳过 RAG")
            return

        texts = [c["embed_text"] for c in chunks]
        vectors = _embed(texts)
        dim = len(vectors[0])

        # 绑定确定性 point id + 向量
        for c, v in zip(chunks, vectors):
            c["qdrant_id"] = str(uuid.uuid5(_NS, f"{note_id}:{c['chunk_index']}"))
            c["vector"] = v

        # 先写 Qdrant（派生副本），再写 PG（权威源 + 状态）
        _upsert_qdrant(note, chunks, dim)
        replace_chunks(session, note_id, chunks)
        set_rag_status(session, task_id, "success")
        session.commit()

    print(
        f"✅ RAG 向量化完成 task({task_id}): {len(chunks)} 分块 → "
        f"Qdrant({COLLECTION}, dim={dim})"
    )
