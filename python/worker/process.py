"""Phase 5/6/7 流水线入口：消费一条 article.tasks 消息，跑通 A→B→C→D→E→F。

流程：
1. 用 Kafka message key(url_hash) 反查 tasks 拿 task_id。
2. 幂等：notes 已有(task_id) → 跳过 A/B/C/D/E，直接返回（重投无害，且避免重复建飞书文档）。
3. 置 tasks.status='processing'。
4. 跑 A(抓取) → 失败置 'failed' 返回（Phase 9 才接重试调度）。
5. 跑 B(Gemini 结构化笔记；薄页面走轻量笔记分支)。
6. 跑 C(落库 notes) 与置 tasks.status='done' 同事务提交。
7. 跑 D(推飞书知识库) → 回写 feishu_url + sync_feishu_status。
8. 跑 E(写 Obsidian) → 回写 obsidian_path + sync_obsidian_status。
9. 跑 F(RAG 切片 + Qdrant 向量化) → 回写 rag_status='success'。

注意：
- A/B 在 DB session 之外执行（避免长事务占用连接）。
- C 与 tasks 状态更新共用一个短事务；D/E 各自独立短事务，失败只置 sync_*=failed，
  不影响已落库的笔记与 task=done（PG 是权威源，飞书/Obsidian 是派生副本）。
- 消费端保证「先落库、后 commit offset」，故本函数成功返回即代表 notes 已落，
  即使之后 offset 提交前崩溃，重投也会因 notes 已存在而安全跳过。
"""
import asyncio

from common.db import SessionLocal
from common.repo_tasks import get_task_by_url_hash, set_task_status
from common.repo_notes import (
    note_exists_for_task,
    get_note_sync_state,
    update_sync,
    set_rag_status,
)
from worker.stages.a_fetch import fetch, MIN_RICH_LEN
from worker.stages.b_generate import generate, build_lightweight_note
from worker.stages.c_persist import persist
from worker.stages.d_push_feishu import push_to_feishu
from worker.stages.e_write_obsidian import write_obsidian
from worker.stages.f_rag import build_and_index


class ProcessingError(Exception):
    """Phase 9: 处理流水线致命失败（A/B/C 阶段）。

    retryable=True 表示可重试（抓取/Gemini/落库抖动），由消费者按重试次数决定
    重投或进 DLQ；retryable=False 表示不可重试（如参数/权限类），直接进 DLQ。
    """

    def __init__(self, message: str, retryable: bool = True):
        super().__init__(message)
        self.retryable = retryable


def process(url_hash: str, payload: dict) -> None:
    url = payload.get("url", "")
    source = payload.get("source", "web")
    if not url:
        print(f"⚠️ 消息无 url，跳过 key={url_hash}")
        return

    # 1) 反查 task_id
    with SessionLocal() as session:
        task = get_task_by_url_hash(session, url_hash)
        if not task:
            print(f"⚠️ 未找到 tasks 行(url_hash={url_hash})，跳过")
            return
        task_id = task["id"]

        # 2) 幂等跳过：notes 已存在 → A/B/C 不再跑（重投无害、避免重复建飞书文档）。
        #    但若派生输出（飞书/Obsidian/RAG）尚未 success，仍按状态补推（backfill/retry）。
        if note_exists_for_task(session, task_id):
            st = get_note_sync_state(session, task_id)
            if st and (st["sync_feishu_status"] != "success"
                       or st["sync_obsidian_status"] != "success"
                       or st["rag_status"] != "success"):
                if st["sync_feishu_status"] != "success" or st["sync_obsidian_status"] != "success":
                    _sync_derivatives(
                        task_id, url, source, st["title"], st["markdown"] or "", st["tags"]
                    )
                if st["rag_status"] != "success":
                    _run_rag(task_id)
                print(f"⚠️ notes 已存在(task_id={task_id})，跳过 A/B；派生输出按状态补推")
            else:
                print(f"⚠️ notes 已存在(task_id={task_id})，全套已完成，跳过")
            return

        # 3) 标记 processing
        set_task_status(session, task_id, "processing")
        session.commit()

    print(f"\n🚀 开始处理 [{source}] 链接: {url}")

    # 4) Stage A — 抓取
    article = asyncio.run(fetch(url))
    if not article["content"]:
        with SessionLocal() as session:
            set_task_status(session, task_id, "failed", error="抓取正文失败/被拦截")
            session.commit()
        print(f"❌ 抓取失败，task({task_id}) 置 failed")
        raise ProcessingError("抓取正文失败/被拦截", retryable=True)

    # 5) Stage B — 生成笔记
    # 薄页面（正文 < MIN_RICH_LEN）跳过 Gemini，直接存轻量笔记，避免浪费额度/生成垃圾摘要。
    content = article["content"]
    if len(content) < MIN_RICH_LEN:
        print(f"📝 正文偏薄({len(content)}字)，跳过 Gemini，存轻量笔记")
        note = build_lightweight_note(url, article["title"], content)
    else:
        try:
            note = generate(url, source, article["title"], content)
        except Exception as e:
            with SessionLocal() as session:
                set_task_status(session, task_id, "failed", error=f"Gemini 生成失败: {e}")
                session.commit()
            print(f"❌ Gemini 生成失败: {e}")
            raise ProcessingError(f"Gemini 生成失败: {e}", retryable=True)

    # 6) Stage C — 落库 notes + 置 done 同事务提交
    try:
        with SessionLocal() as session:
            persist(session, task_id=task_id, url=url, note=note)
            session.commit()
    except Exception as e:
        with SessionLocal() as session:
            set_task_status(session, task_id, "failed", error=f"落库失败: {e}")
            session.commit()
        print(f"❌ 落库失败: {e}")
        raise ProcessingError(f"落库失败: {e}", retryable=True)

    print(f"✅ 笔记已落库 task({task_id}) title={note.get('title')!r}")

    # 7+8) Stage D/E — 推飞书知识库 + 写 Obsidian（派生输出；失败不影响已落库笔记）
    note_title = note.get("title") or article["title"]
    note_md = note.get("markdown", "")
    _sync_derivatives(task_id, url, source, note_title, note_md, note.get("tags", []))

    # 9) Stage F — RAG 切片 + Qdrant 向量化（派生输出；失败不影响已落库笔记）
    _run_rag(task_id)


def _sync_derivatives(
    task_id, url: str, source: str, title, markdown: str, tags: list
) -> None:
    """Stage D+E：把笔记推到飞书知识库并写本地 Obsidian，各自独立短事务回写同步状态。

    任一失败只置对应 sync_*=failed，不影响已落库的笔记与 task=done
    （PG 是权威源，飞书/Obsidian 是派生副本）。在主流程 C 之后、以及
    幂等跳过路径的补推场景共用本函数。
    """
    # Stage D — 推飞书知识库
    try:
        feishu_url = push_to_feishu(title, markdown)
        _mark_sync(task_id, feishu_url=feishu_url, feishu="success")
    except Exception as e:
        _mark_sync(task_id, feishu="failed")
        print(f"⚠️ 飞书知识库写入失败（笔记已落库，不影响）: {e}")

    # Stage E — 写 Obsidian
    try:
        obs_path = write_obsidian(title, markdown, tags, url, source)
        _mark_sync(task_id, obsidian_path=obs_path, obsidian="success")
    except Exception as e:
        _mark_sync(task_id, obsidian="failed")
        print(f"⚠️ Obsidian 写入失败（笔记已落库，不影响）: {e}")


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


def _run_rag(task_id) -> None:
    """Stage F：切片 + 向量化 + 落库；失败只置 rag_status='failed'，不影响已落库笔记。"""
    try:
        build_and_index(task_id)
    except Exception as e:
        _mark_rag(task_id, "failed")
        print(f"⚠️ RAG 向量化失败（笔记已落库，不影响）: {e}")


def _mark_rag(task_id, status: str) -> None:
    """在独立短事务里回写 notes.rag_status（pending/success/failed）。"""
    with SessionLocal() as session:
        set_rag_status(session, task_id, status)
        session.commit()
