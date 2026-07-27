"""离线流水线入口：消费一条 article.tasks 消息，委托 rag.offline.pipeline 跑通 ①~⑧。

本文件只负责「编排与幂等护栏」，具体 stage 实现已全部收敛到 rag/offline/（LangChain 重构版）：
- run_full         : 全新笔记跑 ①抓取→②Gemini→③落库→④+⑤同步→⑥~⑧RAG
- sync_derivatives : 幂等跳过路径补推 ④+⑤
- run_rag          : 幂等跳过路径补跑 ⑥~⑧

流程要点：
1. 用 Kafka message key(url_hash) 反查 tasks 拿 task_id。
2. 幂等：notes 已有(task_id) → 跳过 ①~③，仅按派生状态补推飞书/Obsidian/RAG。
3. 置 tasks.status='processing'。
4. 跑 run_full → ①~⑧（内部已含落库与派生同步）。
5. run_full 抛 ProcessingError（①/②/③ 致命）→ 置 tasks.status='failed' 后上抛给 worker 重试/DLQ。

PG 是权威源；飞书/Obsidian/Qdrant 是派生副本——消费端保证「先落库、后 commit offset」。
"""
from common.db import SessionLocal
from common.repo_tasks import get_task_by_url_hash, set_task_status
from common.repo_notes import note_exists_for_task, get_note_sync_state

from rag.offline.pipeline import run_full, sync_derivatives, run_rag, ProcessingError

# 供 worker_process 导入（重试/DLQ 判定 retryable）
__all__ = ["process", "ProcessingError"]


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

        # 2) 幂等跳过：notes 已存在 → ①~③ 不再跑；派生输出按状态补推。
        if note_exists_for_task(session, task_id):
            st = get_note_sync_state(session, task_id)
            if st and (st["sync_feishu_status"] != "success"
                      or st["sync_obsidian_status"] != "success"
                      or st["rag_status"] != "success"):
                if st["sync_feishu_status"] != "success" or st["sync_obsidian_status"] != "success":
                    sync_derivatives(
                        task_id, url, source, st["title"], st["markdown"] or "", st["tags"]
                    )
                if st["rag_status"] != "success":
                    run_rag(task_id)
                print(f"⚠️ notes 已存在(task_id={task_id})，跳过 ①~③；派生输出按状态补推")
            else:
                print(f"⚠️ notes 已存在(task_id={task_id})，全套已完成，跳过")
            return

        # 3) 标记 processing
        set_task_status(session, task_id, "processing")
        session.commit()

    print(f"\n🚀 开始处理 [{source}] 链接: {url}")

    # 4+5) 跑完整离线流水线（①~⑧）
    try:
        run_full(task_id, url, source)
    except ProcessingError as e:
        with SessionLocal() as session:
            set_task_status(session, task_id, "failed", error=str(e))
            session.commit()
        print(f"❌ 处理失败，task({task_id}) 置 failed: {e}")
        raise
