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

运行：python worker/feishu_router.py
"""
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from kafka import KafkaConsumer
from kafka.serializer import Deserializer

from common.config import KAFKA_BROKER
from common.db import SessionLocal
from common.repo_notes import list_notes

# 注意：rag.retrieve(依赖 qdrant_client) 与 common.feishu_client(依赖 lark_oapi)
# 为重量级依赖，刻意不在模块顶层导入，改为 handle() 内惰性导入，
# 避免模块加载即同时拉起两类客户端（也便于测试时只加载轻量依赖）。

TOPIC = "feishu.commands"
GROUP_ID = "feishu-router"
_MAX_REPLY = 4000  # 飞书文本消息安全长度上限（留余量）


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
    # 惰性导入重量级依赖（qdrant_client / lark_oapi），仅在处理命令时才加载
    from rag.retrieve import ask, retrieve
    from common.feishu_client import send_text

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


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        key_deserializer=_StringDeserializer(),
        value_deserializer=_JsonDeserializer(),
    )
    print(f"📥 飞书命令路由已启动 (broker={KAFKA_BROKER}, topic={TOPIC}, group={GROUP_ID})")
    print("   等待 feishu.commands 消息... (Ctrl+C 退出)")

    for msg in consumer:
        payload = msg.value
        chat_id = payload.get("chat_id") if isinstance(payload, dict) else None
        try:
            reply = handle(payload)
            # 惰性导入飞书发送（依赖 lark_oapi），避免模块加载即拉起
            from common.feishu_client import send_text

            send_text(chat_id, reply)
            print(f"✅ 已回复 chat={chat_id} 命令={payload.get('text','')[:40]!r}")
        except Exception as e:
            # 命令路由：无论成败都提交，避免重复发消息刷屏（回复本身是 at-most-once）
            print(f"❌ 命令处理失败 chat={chat_id}: {e}")
        consumer.commit()


if __name__ == "__main__":
    main()
