"""RAG 离线阶段流水线编排（LangChain 重构版，替代 worker/stages 的 A→F 直连）。

显式串联各单一职责节点（offline 不复用 online 代码，仅共享 rag.common 公共原语）：
  extractor ① 抓取网页（节点 1 / ETL）
  summarizer② Gemini 结构化笔记（节点 2）
  persist    ③ 落库 notes（节点 3，契约不变）
  sync       ④+⑤ 同步飞书知识库 + 写 Obsidian（派生输出）
  chunker    ⑥ 分块（langchain_text_splitters）
  metadata   ⑦b 元数据增强（复用笔记级，不调 LLM）
  embedder   ⑦ 向量化（GoogleGenerativeAIEmbeddings 稠密 + fastembed 稀疏）
  indexer    ⑧ 入库 Qdrant 双向量 + chunks 表

对外暴露：
  run_full(task_id, url, source)         — 全新笔记跑完 ①~⑧
  sync_derivatives(...)                  — 幂等跳过路径补推 ④+⑤
  run_rag(task_id)                       — 幂等跳过路径补跑 ⑥~⑧

PG 是权威源；飞书/Obsidian/Qdrant 是派生副本——任一派生失败不影响已落库笔记与 task=done。
"""
import asyncio

from common.db import SessionLocal
from common.repo_notes import (
    insert_note,
    update_sync,
    set_rag_status,
    get_note_for_rag,
)
from common.repo_tasks import set_task_status

from rag.offline.extractor import fetch, MIN_RICH_LEN
from rag.offline.summarizer import generate, build_lightweight_note
from rag.offline.indexer import index_note
from rag.offline.sync import sync_feishu, sync_obsidian


class ProcessingError(Exception):
    """离线流水线致命失败（①/②/③ 阶段）。

    retryable=True 表示可重试（抓取/Gemini/落库抖动），由消费者按重试次数决定
    重投或进 DLQ；retryable=False 表示不可重试（如参数/权限类），直接进 DLQ。
    """

    def __init__(self, message: str, retryable: bool = True):
        super().__init__(message)
        self.retryable = retryable


# ============================ 节点 3 落库 ============================
def _persist(task_id, url: str, note: dict) -> None:
    """写 notes（结构化字段拆列）+ 置 tasks.status='done'，同事务提交。"""
    with SessionLocal() as session:
        insert_note(
            session,
            task_id=task_id,
            url=url,
            title=note.get("title"),
            markdown=note.get("markdown", ""),
            tags=note.get("tags", []),
            ai_summary=note.get("ai_summary"),
            my_thoughts=note.get("my_thoughts", ""),
            qa=note.get("qa", []),
        )
        set_task_status(session, task_id, "done")
        session.commit()


# ============================ 节点 ④+⑤ 同步回写 ============================
def _mark_sync(
    task_id,
    *,
    feishu_url: str | None = None,
    obsidian_path: str | None = None,
    feishu: str | None = None,
    obsidian: str | None = None,
) -> None:
    """在独立短事务里回写 notes 的飞书/Obsidian 同步结果。"""
    with SessionLocal() as session:
        update_sync(
            session,
            task_id,
            feishu_url=feishu_url,
            obsidian_path=obsidian_path,
            sync_feishu_status=feishu,
            sync_obsidian_status=obsidian,
        )
        session.commit()


def sync_derivatives(
    task_id, url: str, source: str, title, markdown: str, tags: list
) -> None:
    """补推飞书 + Obsidian（幂等跳过路径 / 全新路径共用）。失败只标对应 failed。"""
    feishu_url = sync_feishu(title, markdown)
    _mark_sync(task_id, feishu_url=feishu_url, feishu="success" if feishu_url else "failed")

    obs_path = sync_obsidian(title, markdown, tags, url, source)
    _mark_sync(task_id, obsidian_path=obs_path, obsidian="success" if obs_path else "failed")


# ============================ 节点 ⑥~⑧ RAG ============================
def _mark_rag(task_id, status: str) -> None:
    """在独立短事务里回写 notes.rag_status。"""
    with SessionLocal() as session:
        set_rag_status(session, task_id, status)
        session.commit()


def run_rag(task_id) -> None:
    """切片 + 向量化 + 落库；失败只置 rag_status='failed'，不影响已落库笔记。"""
    try:
        index_note(task_id)
    except Exception as e:
        _mark_rag(task_id, "failed")
        print(f"⚠️ RAG 向量化失败（笔记已落库，不影响）: {e}")


# ============================ 全链路 ①~⑧ ============================
def run_full(task_id, url: str, source: str = "web") -> dict:
    """跑通一篇笔记的完整离线处理，返回 note dict。

    ① 抓取 → ② Gemini 笔记 → ③ 落库 → ④+⑤ 同步 → ⑥~⑧ RAG。
    ①/② 失败抛 ProcessingError（由 worker 重试/DLQ）；④⑤/⑥~⑧ 失败不致命。
    """
    # ① ETL / 抓取
    article = asyncio.run(fetch(url))
    if not article["content"]:
        raise ProcessingError("抓取正文失败/被拦截", retryable=True)
    content = article["content"]

    # ② Gemini 结构化笔记（薄页面走轻量分支，不调 LLM）
    if len(content) < MIN_RICH_LEN:
        print(f"📝 正文偏薄({len(content)}字)，跳过 Gemini，存轻量笔记")
        note = build_lightweight_note(url, article["title"], content)
    else:
        try:
            note = generate(url, source, article["title"], content)
        except Exception as e:
            raise ProcessingError(f"Gemini 生成失败: {e}", retryable=True)

    # ③ 落库 notes + 置 done 同事务提交
    try:
        _persist(task_id, url, note)
    except Exception as e:
        raise ProcessingError(f"落库失败: {e}", retryable=True)

    print(f"✅ 笔记已落库 task({task_id}) title={note.get('title')!r}")

    # ④+⑤ 同步飞书知识库 + 写 Obsidian（派生输出；失败不影响已落库笔记）
    note_title = note.get("title") or article["title"]
    note_md = note.get("markdown", "")
    sync_derivatives(task_id, url, source, note_title, note_md, note.get("tags", []))

    # ⑥~⑧ 切片 + 元数据增强 + 向量化 + 入库 Qdrant
    run_rag(task_id)

    return note
