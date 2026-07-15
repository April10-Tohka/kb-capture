"""Phase 5 流水线入口：消费一条 article.tasks 消息，跑通 A→B→C。

流程：
1. 用 Kafka message key(url_hash) 反查 tasks 拿 task_id。
2. 幂等：notes 已有(task_id) → 跳过 A/B，直接返回（重投无害）。
3. 置 tasks.status='processing'。
4. 跑 A(抓取) → 失败置 'failed' 返回（Phase 9 才接重试调度）。
5. 跑 B(Gemini 结构化笔记)。
6. 跑 C(落库 notes) 与置 tasks.status='done' 同事务提交。

注意：A/B 在 DB session 之外执行（避免长事务占用连接）；C 与状态更新共用一个
短事务。消费端保证「先落库、后 commit offset」，故本函数成功返回即代表 notes 已落，
即使之后 offset 提交前崩溃，重投也会因 notes 已存在而安全跳过。
"""
import asyncio

from common.db import SessionLocal
from common.repo_tasks import get_task_by_url_hash, set_task_status
from common.repo_notes import note_exists_for_task
from worker.stages.a_fetch import fetch, MIN_RICH_LEN
from worker.stages.b_generate import generate, build_lightweight_note
from worker.stages.c_persist import persist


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

        # 2) 幂等跳过
        if note_exists_for_task(session, task_id):
            print(f"⚠️ notes 已存在(task_id={task_id})，跳过 A/B（重投幂等）")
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
        return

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
            return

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
        return

    print(f"✅ 笔记已落库 task({task_id}) title={note.get('title')!r}")
