"""Phase 8 飞书命令路由：消费 feishu.commands，解析命令并回复发飞书。

链路：飞书群发 `/ask xxx` → Go 检测为命令 → 转发 feishu.commands(Kafka)
       → 本消费者解析 → 调 retrieve/ask → 经 common.feishu_client.send_text 发回群内。

命令：
  /ask <问题>          检索知识库并让 Gemini 合成中文答案（带引用）
  /search <关键词>     列出最相关分块（不调 Gemini）
  /notes               列出最近笔记及其同步状态
  /help                显示命令帮助
  问：<问题>           等价于 /ask（中文习惯写法）
  其他以 / 开头        视为未知命令，返回帮助

Phase 9 可靠性增强（幂等/重试/DLQ）：
- 按 message_id(飞书消息 id, 也是 Kafka key) 做持久化幂等：已处理过的消息（成功或失败）
  在 earliest 重放 / 崩溃前未提交 offset 时直接跳过，避免向飞书群重复发答案。
- 瞬时错误（下游抖动/网络）重试最多 _MAX_RETRIES 次（指数退避）。
- 非瞬时错误（权限/scope 类）或重试耗尽 → 发布到 feishu.commands.dlq 并提交 offset，
  不再无限重投刷屏。

运行：python worker/feishu_router.py
"""
import json
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from kafka import KafkaConsumer
from kafka.serializer import Deserializer

from common.config import KAFKA_BROKER
from common.db import SessionLocal
from common.repo_notes import list_notes
from common.repo_commands import (
    command_already_processed,
    mark_command_processed,
    ensure_processed_commands,
)
from common.kafka_producer import publish
from common.topics import FEISHU_COMMANDS, FEISHU_COMMANDS_DLQ

# 注意：rag.retrieve(依赖 qdrant_client) 与 common.feishu_client(依赖 lark_oapi)
# 为重量级依赖，刻意不在模块顶层导入，改为 handle() 内惰性导入，
# 避免模块加载即同时拉起两类客户端（也便于测试时只加载轻量依赖）。

GROUP_ID = "feishu-router"
_MAX_REPLY = 4000  # 飞书文本消息安全长度上限（留余量）
_MAX_RETRIES = 3  # 瞬时错误最多重试次数
_RETRY_BASE = 1.0  # 退避基数(秒)：第 n 次重试 sleep _RETRY_BASE * n
# 非瞬时错误标记：权限/scope/参数类不应重试，直接进 DLQ
_NON_RETRY_MARKERS = ("access denied", "9999", "scope", "permission", "invalid")


class _StringDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return data.decode("utf-8") if data else None


class _JsonDeserializer(Deserializer):
    def deserialize(self, topic, data):
        return json.loads(data.decode("utf-8")) if data else None


def parse_command(text: str) -> tuple[str | None, str]:
    """返回 (command, args)。command=None 表示非命令（兜底当 ask 处理）。"""
    t = (text or "").strip()
    if re.match(r"^问[：:]\s*", t):
        return "ask", t[2:].strip()
    if t.startswith("/"):
        parts = t[1:].split(None, 1)
        cmd = parts[0].lower()
        args = parts[1].strip() if len(parts) > 1 else ""
        return cmd, args
    return None, t


def _fmt_ask(res: dict) -> str:
    lines = [res.get("answer", ""), "", "📚 来源："]
    for i, c in enumerate(res.get("citations", []), 1):
        tag = c.get("heading") or c.get("chunk_type") or ""
        line = f"  [{i}] 《{c.get('title')}》"
        if tag:
            line += f" - {tag}"
        if c.get("source_url"):
            line += f"\n      {c['source_url']}"
        lines.append(line)
    return "\n".join(lines)


def _fmt_search(hits: list) -> str:
    lines = [f"🔍 检索到 {len(hits)} 个相关分块："]
    for i, h in enumerate(hits, 1):
        content = (h.get("content") or "").replace("\n", " ")
        if len(content) > 200:
            content = content[:200] + "…"
        head = f"  [{i}] 《{h.get('title')}》"
        if h.get("heading"):
            head += f" - {h['heading']}"
        lines.append(head)
        lines.append(f"      ({h.get('chunk_type')}, score={h.get('score')}) {content}")
    return "\n".join(lines)


def _fmt_notes(limit: int = 10) -> str:
    with SessionLocal() as s:
        rows = list_notes(s, limit=limit)
    if not rows:
        return "📓 知识库暂时还没有笔记，先去丢几篇链接吧～"
    lines = [f"📓 最近 {len(rows)} 篇笔记："]
    for i, n in enumerate(rows, 1):
        tags = ",".join(n["tags"]) if n["tags"] else "-"
        lines.append(f"  {i}. 《{n['title']}》")
        lines.append(
            f"     tags={tags} | feishu={n['sync_feishu_status']} "
            f"obsidian={n['sync_obsidian_status']} rag={n['rag_status']}"
        )
    return "\n".join(lines)


def _truncate(text: str) -> str:
    if len(text) <= _MAX_REPLY:
        return text
    return text[: _MAX_REPLY - 30] + "\n…（内容过长已截断）"


def handle(payload: dict) -> str:
    """处理一条命令，返回要发回飞书的文本。"""
    # 惰性导入重量级依赖（qdrant_client），仅在处理命令时才加载
    from rag.retrieve import ask, retrieve

    chat_id = payload.get("chat_id")
    text = payload.get("text", "")
    if not chat_id:
        raise ValueError("payload 缺少 chat_id，无法回复发飞书")

    cmd, args = parse_command(text)

    if cmd == "ask" or cmd is None:
        if not args:
            return "请输入问题，例如：/ask 分库分表后怎么做跨库 Join"
        return _truncate(_fmt_ask(ask(args, top_k=5)))

    if cmd == "search":
        if not args:
            return "请输入关键词，例如：/search 多租户智能体"
        hits = retrieve(args, top_k=5)
        return _truncate(_fmt_search(hits)) if hits else "未检索到相关分块。"

    if cmd == "notes":
        return _truncate(_fmt_notes())

    # help 或未知命令
    return (
        "🤖 知识库命令帮助：\n"
        "  /ask <问题>      检索并合成答案（带引用）\n"
        "  /search <关键词>  列出最相关分块\n"
        "  /notes           列出最近笔记及同步状态\n"
        "  /help            显示本帮助\n"
        "  问：<问题>       等价于 /ask\n"
        "\n示例：/ask 分库分表后怎么做跨库 Join"
    )


def _try_handle(message_id, chat_id, text) -> tuple[bool, str | None, str | None]:
    """带重试的处理：返回 (成功?, 回复文本, 最后错误)。

    瞬时错误（检索/LLM/发消息抖动）重试 _MAX_RETRIES 次（指数退避）；
    非瞬时错误（权限/scope 类）直接判定失败，不重试。
    回复文本只计算一次（缓存），重试仅重发放飞书消息。
    """
    last_err = None
    reply = None
    for attempt in range(1, _MAX_RETRIES + 1):
        try:
            if reply is None:
                # 惰性导入发送客户端（依赖 lark_oapi）
                from common.feishu_client import send_text
                reply = handle({"chat_id": chat_id, "text": text, "message_id": message_id})
            send_text(chat_id, reply)
            return True, reply, None
        except Exception as e:
            last_err = str(e)
            low = last_err.lower()
            if any(m in low for m in _NON_RETRY_MARKERS):
                return False, reply, last_err  # 非瞬时，直接失败
            if attempt < _MAX_RETRIES:
                time.sleep(_RETRY_BASE * attempt)
    return False, reply, last_err


def _to_dlq(message_id, payload, error: str) -> None:
    """把处理失败的消息发布到 DLQ（失败不致命，仅记录）。"""
    try:
        publish(
            FEISHU_COMMANDS_DLQ,
            message_id,
            {"original": payload, "error": error, "failed_at": time.time()},
        )
    except Exception as e:
        print(f"⚠️ 发布到 DLQ 失败 message_id={message_id}: {e}")


def main() -> None:
    # 自愈合：确保幂等表存在（防御迁移 0005 未落库导致 router 在首条消息处静默崩溃）
    try:
        with SessionLocal() as s:
            ensure_processed_commands(s)
        print("✓ processed_commands 表已就绪（缺失则自动创建）")
    except Exception as e:
        print(f"⚠️ 无法确保 processed_commands 表: {e}（仍继续，消息级 DB 错误会被隔离）")

    consumer = KafkaConsumer(
        FEISHU_COMMANDS,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=GROUP_ID,
        enable_auto_commit=False,
        # 命令路由：无提交位点时从最早位置开始，确保停机期间的积压命令在重启后被补处理。
        # 配合 processed_commands 持久化幂等，重放不会向飞书群重复发答案。
        auto_offset_reset="earliest",
        key_deserializer=_StringDeserializer(),
        value_deserializer=_JsonDeserializer(),
    )
    print(f"📥 飞书命令路由已启动 (broker={KAFKA_BROKER}, topic={FEISHU_COMMANDS}, group={GROUP_ID})")
    print("   等待 feishu.commands 消息... (Ctrl+C 退出)")

    for msg in consumer:
        payload = msg.value
        if not isinstance(payload, dict):
            consumer.commit()
            continue
        message_id = payload.get("message_id")
        chat_id = payload.get("chat_id")
        text = payload.get("text", "")

        # 1) 持久化幂等：已处理过（成功/失败都算）直接跳过，避免重放导致重复发飞书/重复进 DLQ
        #    DB 查询异常时降级为「继续处理」，不让单条 DB 抖动杀死整个消费者。
        if message_id:
            try:
                with SessionLocal() as s:
                    if command_already_processed(s, message_id):
                        print(f"⏭️ 已处理过 message_id={message_id}，跳过（幂等）")
                        consumer.commit()
                        continue
            except Exception as db_err:
                print(f"⚠️ 幂等查询失败 message_id={message_id}: {db_err}（降级为继续处理）")

        # 2) 毒消息：缺 chat_id 无法回复，直接进 DLQ
        if not chat_id:
            _to_dlq(message_id, payload, "missing chat_id")
            consumer.commit()
            print(f"💀 命令缺 chat_id，已进 DLQ message_id={message_id}")
            continue

        # 3) 解析命令（仅用于记录/标记），重试处理
        cmd, args = parse_command(text)
        ok, reply, last_err = _try_handle(message_id, chat_id, text)

        if ok:
            # 先持久化「已处理」，再提交 Kafka offset：
            # 崩溃窗口(发成功→提交前)极小，且重放时本表已存在会跳过，保证不重复发。
            try:
                with SessionLocal() as s:
                    mark_command_processed(
                        s, message_id, chat_id=chat_id, command=cmd, args=args, status="done"
                    )
                    s.commit()
            except Exception as db_err:
                print(f"⚠️ 标记 processed 失败(不影响已回复) message_id={message_id}: {db_err}")
            consumer.commit()
            print(f"✅ 已回复 chat={chat_id} 命令={text[:40]!r}")
        else:
            # 标记失败 + 进 DLQ + 提交 offset（不再无限重投）
            try:
                with SessionLocal() as s:
                    mark_command_processed(
                        s, message_id, chat_id=chat_id, command=cmd, args=args,
                        status="failed", error=last_err,
                    )
                    s.commit()
            except Exception as db_err:
                print(f"⚠️ 标记 processed(failed) 失败 message_id={message_id}: {db_err}")
            _to_dlq(message_id, payload, last_err or "unknown error")
            consumer.commit()
            print(f"❌ 命令处理失败(已进DLQ) chat={chat_id}: {last_err}")


if __name__ == "__main__":
    main()
