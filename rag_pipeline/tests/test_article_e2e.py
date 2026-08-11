"""M5 端到端验收(见 docs/temp.md §20/§23): 给定一条 rag.article.ready 消息,
assemble_asset 必须在本地产出"完整 Article Asset"——

    articles/{article_id}/
    ├── article.md          # 标题/作者/发布时间/AI摘要/Category/Tags/Concepts/知识整理/原文全文/原文URL
    ├── metadata.json       # 五段结构, 可独立描述 Asset
    └── snapshot/
        ├── raw.html        # 抓取原文
        └── meta.json       # 抓取事实

并产出契约形 rag.chunk.ready value(含 point_id)。

本测试只依赖 core 纯逻辑层(不含 Kafka/DB/LLM), 可在受管 Python 下运行。
真实 Kafka/DB 交互在 services/article_service.py, 其端到端测试见 test_article_service_e2e.py(venv 下运行)。
"""
import json
import os
import tempfile
import unittest
import uuid
from pathlib import Path

from rag_pipeline.core import article as article_mod
from rag_pipeline.core import article_assembler
from rag_pipeline.core import chunk as chunk_mod
from rag_pipeline.core.article import ArticleGenerator
from rag_pipeline.core import ulid_util
from rag_pipeline.storage import raw_snapshot

_CROCKFORD = ulid_util._CROCKFORD

_CANNED = {
    "title": "深入理解 Kafka Exactly Once",
    "summary": "介绍幂等 Producer 与事务协调器如何实现 EOS。",
    "category": "distributed-system",
    "tags": ["kafka", "exactly-once", "transaction"],
    "concepts": ["idempotent-producer", "transaction-coordinator"],
    "knowledge_notes": (
        "## 核心原理\nKafka 通过幂等 Producer 对消息去重。\n\n"
        "## 事务\n事务协调器统一管理 offset 提交与消息写入。"
    ),
}


class FakeGenerator(ArticleGenerator):
    """覆写 _call_llm, 免真实 Gemini 调用。"""

    def __init__(self, canned: dict):
        super().__init__(api_key="fake")
        self._canned = canned

    def _call_llm(self, prompt: str) -> dict:
        return self._canned


# 真实长度正文, 用于触发多 chunk(并验证分块前已去掉 front matter)
_SAMPLE_MD = """# Kafka Exactly Once 是什么

Exactly Once Semantics(EOS) 保证消息"恰好一次"被处理。

## 幂等 Producer

幂等 Producer 通过 sequence number 去重, 即使 broker 重试也不会重复写入。

## 事务

事务协调器(Transaction Coordinator)统一管理事务状态, 把"消费 offset + 生产消息"放进同一事务。

## Consumer Offset

消费者把处理进度(offset)也作为事务的一部分提交, 实现精准一次。

## 为什么需要 EOS

在金融、计费等场景, 重复或丢失一条消息都可能造成资损, 因此 EOS 是关键能力。
"""


def _fake_chunk_fn(url, body, size, overlap):
    """产契约形 chunk(point_id/text/section_path/chunk_index/token_count), 便于验证 rag.chunk.ready。"""
    step = max(size - overlap, 1)
    chunks = []
    idx = 0
    for i in range(0, len(body), step):
        piece = body[i:i + size]
        if not piece.strip():
            continue
        chunks.append({
            "point_id": str(chunk_mod.make_point_id(url, idx)),
            "text": piece,
            "section_path": "",
            "chunk_index": idx,
            "token_count": len(piece),
        })
        idx += 1
    return chunks


class TestArticleAssetEndToEnd(unittest.TestCase):
    def test_full_asset_on_disk(self):
        with tempfile.TemporaryDirectory() as tmp:
            library_dir = os.path.join(tmp, "library")
            raw_dir = os.path.join(tmp, "raw")
            os.makedirs(raw_dir)

            url = "https://example.com/kafka-exactly-once"
            content_hash = "sha256:abc123def456"
            # 预置 fetcher 落盘: raw.html + meta.json(同源, ArticleService 会迁到 snapshot/)
            raw_html_path = raw_snapshot.save_snapshot(
                url, raw_dir, "<html><body>raw page</body></html>", 200,
                "text/html", final_url=url, fetch_method="http",
            )

            value = {
                "url": url,
                "markdown": _SAMPLE_MD,
                "title": "原标题(应被模型标题覆盖)",
                "author": "张三",
                "lang": "zh",
                "published_time": "2026-03-12",
                "content_hash": content_hash,
                "final_url": url,
                "raw_html_path": str(raw_html_path),
            }

            gen = FakeGenerator(_CANNED)
            article_id, chunk_value = article_assembler.assemble_asset(
                value, library_dir=library_dir, generator=gen, chunk_fn=_fake_chunk_fn,
            )

            # --- article_id 是合法 ULID ---
            self.assertEqual(len(article_id), 26)
            for c in article_id:
                self.assertIn(c, _CROCKFORD)

            adir = Path(library_dir) / "articles" / article_id

            # --- 1. article.md ---
            md_path = adir / "article.md"
            self.assertTrue(md_path.exists(), "article.md 必须存在")
            md = md_path.read_text(encoding="utf-8")
            # docs §20 必备项
            self.assertIn(article_id, md)
            self.assertIn("# 深入理解 Kafka Exactly Once", md)          # 模型返回标题(覆盖原标)
            self.assertIn("> **作者**：张三", md)
            self.assertIn("> **发布时间**：2026-03-12", md)
            self.assertIn(f"> **原文**：{url}", md)
            self.assertIn("## AI 摘要", md)
            self.assertIn("## 核心知识点", md)
            self.assertIn("- idempotent-producer", md)                 # Concepts
            self.assertIn("## 技术标签", md)
            self.assertIn("`kafka`", md)                              # Tags
            self.assertIn("## 知识整理", md)
            self.assertIn("## 我的资料信息", md)
            self.assertIn("Category: distributed-system", md)
            self.assertIn("# 原文全文", md)
            # 原文正文确实被并入
            self.assertIn("事务协调器", md)
            self.assertIn("Exactly Once Semantics", md)
            # 原文与 AI 整理严格分隔(有 ---)
            self.assertIn("\n---\n", md)

            # --- 2. metadata.json(五段结构) ---
            meta_path = adir / "metadata.json"
            self.assertTrue(meta_path.exists(), "metadata.json 必须存在")
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            self.assertEqual(meta["schema_version"], 1)
            self.assertEqual(meta["article_id"], article_id)
            for sec in ("source", "content", "ai", "collection", "snapshot"):
                self.assertIn(sec, meta, f"metadata 缺段: {sec}")
            self.assertEqual(meta["source"], {"url": url, "source_type": "blog", "final_url": url})
            self.assertEqual(meta["content"]["title"], "深入理解 Kafka Exactly Once")
            self.assertEqual(meta["content"]["author"], "张三")
            self.assertEqual(meta["content"]["published_at"], "2026-03-12")
            self.assertEqual(meta["content"]["language"], "zh")
            self.assertEqual(meta["content"]["content_hash"], content_hash)
            self.assertEqual(meta["ai"]["summary"], _CANNED["summary"])
            self.assertEqual(meta["ai"]["category"], "distributed-system")
            self.assertEqual(meta["ai"]["tags"], _CANNED["tags"])
            self.assertEqual(meta["ai"]["concepts"], _CANNED["concepts"])
            self.assertEqual(meta["ai"]["model"], "gemini-2.5-flash")
            self.assertEqual(meta["collection"]["saved_from"], "feishu")
            self.assertEqual(meta["snapshot"], {
                "path": "snapshot/raw.html", "meta_path": "snapshot/meta.json",
            })

            # --- 3. snapshot/raw.html + snapshot/meta.json ---
            snap_html = adir / "snapshot" / "raw.html"
            snap_meta = adir / "snapshot" / "meta.json"
            self.assertTrue(snap_html.exists(), "snapshot/raw.html 必须存在(§20)")
            self.assertTrue(snap_meta.exists(), "snapshot/meta.json 必须存在(§20)")
            self.assertEqual(snap_html.read_text(encoding="utf-8"), "<html><body>raw page</body></html>")
            snap_meta_obj = json.loads(snap_meta.read_text(encoding="utf-8"))
            self.assertEqual(snap_meta_obj["url"], url)
            self.assertEqual(snap_meta_obj["fetch_method"], "http")
            # 迁移后 data/raw 源文件应被移走
            self.assertFalse(Path(raw_html_path).exists())
            self.assertFalse(Path(str(raw_html_path) + ".meta.json").exists())

            # --- 4. rag.chunk.ready value(契约形) ---
            self.assertEqual(chunk_value["url"], url)
            self.assertEqual(chunk_value["content_hash"], content_hash)
            chunks = chunk_value["chunks"]
            self.assertGreaterEqual(len(chunks), 2, "正文应被切成多个 chunk")
            seen_indices = set()
            for ch in chunks:
                # 契约: point_id(确定性 uuid5) + text + section_path + chunk_index + token_count
                self.assertIn("point_id", ch)
                self.assertTrue(uuid.UUID(ch["point_id"]), "point_id 应是合法 UUID")
                self.assertIn("text", ch)
                self.assertIn("section_path", ch)
                self.assertIn("chunk_index", ch)
                self.assertIn("token_count", ch)
                # 分块正文不应含 YAML front matter
                self.assertNotIn("schema_version", ch["text"])
                self.assertNotIn("article_id:", ch["text"])
                seen_indices.add(ch["chunk_index"])
            # chunk_index 连续 0..n-1
            self.assertEqual(seen_indices, set(range(len(chunks))))


if __name__ == "__main__":
    unittest.main()
