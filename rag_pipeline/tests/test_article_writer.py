import json
import os
import tempfile
import unittest
from pathlib import Path

from rag_pipeline.core import article as article_mod
from rag_pipeline.core import metadata as metadata_mod
from rag_pipeline.core.article_writer import render_article_md, strip_front_matter
from rag_pipeline.core.article import ArticleGenerator, KnowledgeArticle
from rag_pipeline.core import ulid_util
from rag_pipeline.core import article_assembler

_CROCKFORD = ulid_util._CROCKFORD


class FakeGenerator(ArticleGenerator):
    """覆写 _call_llm, 免真实 Gemini 调用。"""

    def __init__(self, canned: dict):
        super().__init__(api_key="fake")
        self._canned = canned

    def _call_llm(self, prompt: str) -> dict:
        return self._canned


_CANNED = {
    "title": "深入理解 Kafka Exactly Once",
    "summary": "介绍幂等 Producer 与事务协调器如何实现 EOS。",
    "category": "distributed-system",
    "tags": ["kafka", "exactly-once", "transaction"],
    "concepts": ["idempotent-producer", "transaction-coordinator"],
    "knowledge_notes": "## 核心原理\nKafka 通过幂等 Producer 去重。\n\n## 事务\n事务协调器管理 offset 提交。",
}


class TestRenderArticleMd(unittest.TestCase):
    def _ka(self) -> KnowledgeArticle:
        return KnowledgeArticle.from_dict(_CANNED)

    def test_renders_expected_sections(self):
        md = render_article_md(
            article=self._ka(), original_markdown="# 原文标题\n\n正文内容。",
            url="https://x.com/a", article_id="01K2ABCXYZ123",
            saved_at="2026-08-11T15:30:00+00:00", source_type="blog",
            author="张三", published_at="2026-03-12",
        )
        self.assertIn("schema_version: 1", md)
        self.assertIn("article_id: 01K2ABCXYZ123", md)
        self.assertIn("# 深入理解 Kafka Exactly Once", md)
        self.assertIn("> **作者**：张三", md)
        self.assertIn("> **原文**：https://x.com/a", md)
        self.assertIn("## AI 摘要", md)
        self.assertIn("## 核心知识点", md)
        self.assertIn("- idempotent-producer", md)
        self.assertIn("## 技术标签", md)
        self.assertIn("`kafka` `exactly-once` `transaction`", md)
        self.assertIn("## 知识整理", md)
        self.assertIn("## 我的资料信息", md)
        self.assertIn("Category: distributed-system", md)
        self.assertIn("- 来源: blog", md)
        self.assertIn("---", md)  # 分隔符
        self.assertIn("# 原文全文", md)
        self.assertIn("> 以下内容为收藏时抓取并清洗后的原文。", md)
        self.assertIn("# 原文标题", md)
        self.assertIn("正文内容。", md)

    def test_strip_front_matter(self):
        md = render_article_md(
            article=self._ka(), original_markdown="orig", url="u", article_id="id",
            saved_at="t", source_type="blog",
        )
        stripped = strip_front_matter(md)
        self.assertNotIn("schema_version", stripped)
        self.assertNotIn("article_id", stripped)
        self.assertIn("## AI 摘要", stripped)
        self.assertIn("orig", stripped)


class TestBuildMetadataJson(unittest.TestCase):
    def test_structure(self):
        ka = KnowledgeArticle.from_dict(_CANNED)
        m = metadata_mod.build_metadata_json(
            article_id="01K2ABCXYZ123", url="https://x.com/a", final_url="https://x.com/a",
            source_type="blog", content_hash="abc123", article=ka, model="gemini-2.5-flash",
            saved_at="2026-08-11T15:30:00+00:00", saved_from="feishu",
            author="张三", published_at="2026-03-12", language="zh",
        )
        self.assertEqual(m["schema_version"], 1)
        self.assertEqual(m["article_id"], "01K2ABCXYZ123")
        self.assertEqual(m["source"], {"url": "https://x.com/a", "source_type": "blog", "final_url": "https://x.com/a"})
        self.assertEqual(m["content"]["title"], "深入理解 Kafka Exactly Once")
        self.assertEqual(m["content"]["author"], "张三")
        self.assertEqual(m["content"]["published_at"], "2026-03-12")
        self.assertEqual(m["content"]["language"], "zh")
        self.assertEqual(m["content"]["content_hash"], "abc123")
        self.assertEqual(m["ai"]["summary"], "介绍幂等 Producer 与事务协调器如何实现 EOS。")
        self.assertEqual(m["ai"]["category"], "distributed-system")
        self.assertEqual(m["ai"]["tags"], ["kafka", "exactly-once", "transaction"])
        self.assertEqual(m["ai"]["model"], "gemini-2.5-flash")
        self.assertEqual(m["collection"], {"saved_at": "2026-08-11T15:30:00+00:00", "saved_from": "feishu"})
        self.assertEqual(m["snapshot"], {"path": "snapshot/raw.html", "meta_path": "snapshot/meta.json"})


class TestAssembleAsset(unittest.TestCase):
    def _fake_chunks(self, url, body, size, overlap):
        return [{"point_id": "pid-0", "text": body[:10], "section_path": "", "chunk_index": 0, "token_count": 10}]

    def test_assemble_writes_asset_and_chunk_value(self):
        with tempfile.TemporaryDirectory() as tmp:
            library_dir = os.path.join(tmp, "library")
            raw_dir = os.path.join(tmp, "raw")
            os.makedirs(raw_dir)
            # 准备 data/raw 下的 snapshot(html + meta), 供迁移
            raw_html = Path(raw_dir) / "abcdef1234567890.html"
            raw_html.write_text("<html>raw</html>", encoding="utf-8")
            (Path(raw_dir) / "abcdef1234567890.meta.json").write_text(
                json.dumps({"url": "https://x.com/a", "fetch_method": "http"}), encoding="utf-8"
            )

            value = {
                "url": "https://x.com/a",
                "markdown": "# 原文标题\n\n正文内容。",
                "title": "原标",
                "author": "张三",
                "lang": "zh",
                "published_time": "2026-03-12",
                "content_hash": "deadbeef",
                "final_url": "https://x.com/a",
                "raw_html_path": str(raw_html),
            }
            gen = FakeGenerator(_CANNED)
            article_id, chunk_value = article_assembler.assemble_asset(
                value, library_dir=library_dir, generator=gen, chunk_fn=self._fake_chunks
            )

            # article_id 是合法 ULID(26 字符, 在 CROCKFORD 字母表内)
            self.assertEqual(len(article_id), 26)
            for c in article_id:
                self.assertIn(c, _CROCKFORD)

            # 文件齐全
            adir = Path(library_dir) / "articles" / article_id
            self.assertTrue((adir / "article.md").exists())
            self.assertTrue((adir / "metadata.json").exists())
            # snapshot 已迁移
            self.assertTrue((adir / "snapshot" / "raw.html").exists())
            # 迁移后 data/raw 源文件应被移走
            self.assertFalse(raw_html.exists())

            # article.md 内容校验
            md_text = (adir / "article.md").read_text(encoding="utf-8")
            self.assertIn(article_id, md_text)
            self.assertIn("深入理解 Kafka Exactly Once", md_text)  # 模型返回的标题
            self.assertIn("# 原文标题", md_text)
            self.assertIn("正文内容。", md_text)

            # metadata.json 校验
            meta = json.loads((adir / "metadata.json").read_text(encoding="utf-8"))
            self.assertEqual(meta["article_id"], article_id)
            self.assertEqual(meta["content"]["title"], "深入理解 Kafka Exactly Once")
            self.assertEqual(meta["ai"]["model"], "gemini-2.5-flash")

            # chunk.ready value
            self.assertEqual(chunk_value["url"], "https://x.com/a")
            self.assertEqual(chunk_value["content_hash"], "deadbeef")
            self.assertEqual(len(chunk_value["chunks"]), 1)
            self.assertEqual(chunk_value["chunks"][0]["point_id"], "pid-0")

    def test_assemble_skips_migration_when_raw_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            library_dir = os.path.join(tmp, "library")
            value = {
                "url": "https://x.com/b", "markdown": "body", "content_hash": "h",
                "raw_html_path": "/no/such/file.html",
            }
            gen = FakeGenerator(_CANNED)
            article_id, chunk_value = article_assembler.assemble_asset(
                value, library_dir=library_dir, generator=gen, chunk_fn=self._fake_chunks
            )
            adir = Path(library_dir) / "articles" / article_id
            self.assertTrue((adir / "article.md").exists())
            self.assertFalse((adir / "snapshot" / "raw.html").exists())  # 无源则跳过迁移
            self.assertEqual(chunk_value["url"], "https://x.com/b")

    def test_assemble_backfills_meta_when_fetch_meta_missing(self):
        """抓取期 meta.json 缺失时, 仍应迁移 raw.html 并补写最小 snapshot/meta.json(docs §20 验收)。"""
        with tempfile.TemporaryDirectory() as tmp:
            library_dir = os.path.join(tmp, "library")
            raw_dir = os.path.join(tmp, "raw")
            os.makedirs(raw_dir)
            raw_html = Path(raw_dir) / "abcdef1234567890.html"
            raw_html.write_text("<html>raw only</html>", encoding="utf-8")
            # 故意只写 html, 不写 .meta.json

            value = {
                "url": "https://x.com/c", "markdown": "body", "content_hash": "h2",
                "final_url": "https://x.com/c", "raw_html_path": str(raw_html),
            }
            gen = FakeGenerator(_CANNED)
            article_id, _ = article_assembler.assemble_asset(
                value, library_dir=library_dir, generator=gen, chunk_fn=self._fake_chunks
            )
            adir = Path(library_dir) / "articles" / article_id
            self.assertTrue((adir / "snapshot" / "raw.html").exists())
            meta_path = adir / "snapshot" / "meta.json"
            self.assertTrue(meta_path.exists(), "缺失 fetch meta 时应补写 snapshot/meta.json")
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            self.assertEqual(meta["url"], "https://x.com/c")
            self.assertEqual(meta["raw_file"], "raw.html")
            self.assertIn("regenerated by ArticleService", meta.get("note", ""))
            # 源 raw.html 已被移走
            self.assertFalse(raw_html.exists())


if __name__ == "__main__":
    unittest.main()
