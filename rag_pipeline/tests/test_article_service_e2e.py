"""M5 服务级端到端: 直接驱动 ArticleService.handle()(见 docs/temp.md §16/§18)。

消费 rag.article.ready → AI 知识整理 → 写 Article Asset → 产 rag.chunk.ready。

本测试需要 dotenv/psycopg/kafka(在 venv 中), 因此受管 Python 下整文件 skip;
运行 `rag_pipeline/venv/bin/python -m unittest tests.test_article_service_e2e` 即可执行。
为免真实 Kafka/DB, 用 FakeRepo/FakeProducer 注入, 且 BaseConsumer 已改为懒连接(不在 __init__ 建 broker)。
"""
import os
import tempfile
import unittest
from pathlib import Path

try:
    from rag_pipeline.services.article_service import ArticleService
    from rag_pipeline.kafka_io.topics import RAG_CHUNK_READY
    _DEPENDENCIES_OK = True
except Exception:  # dotenv/psycopg/kafka 未安装(受管 Python) → 跳过
    ArticleService = None
    RAG_CHUNK_READY = "rag.chunk.ready"
    _DEPENDENCIES_OK = False

from rag_pipeline.core import article as article_mod
from rag_pipeline.storage import raw_snapshot


_CANNED = {
    "title": "深入理解 Kafka Exactly Once",
    "summary": "介绍幂等 Producer 与事务协调器如何实现 EOS。",
    "category": "distributed-system",
    "tags": ["kafka", "exactly-once", "transaction"],
    "concepts": ["idempotent-producer", "transaction-coordinator"],
    "knowledge_notes": "## 核心原理\nKafka 通过幂等 Producer 去重。",
}


class FakeGenerator(article_mod.ArticleGenerator):
    def __init__(self, canned):
        super().__init__(api_key="fake")
        self._canned = canned

    def _call_llm(self, prompt):
        return self._canned


class FakeRepo:
    def __init__(self):
        self.calls = []

    def set_status(self, url, status, error_message=None):
        self.calls.append(("set_status", url, status))

    def set_article_asset(self, url, *, article_id, article_path, ai_metadata_version, ai_generated_at):
        self.calls.append(("set_article_asset", url, article_id, article_path, ai_metadata_version))


class FakeProducer:
    def __init__(self):
        self.sent = []

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))

    def close(self):
        pass


class FakeCfg:
    kafka_bootstrap = "localhost:9092"
    gemini_api_key = "fake"
    article_model = "gemini-2.5-flash"
    library_dir = ""


class TestArticleServiceE2E(unittest.TestCase):
    def test_handle_writes_asset_and_produces_chunk_ready(self):
        if not _DEPENDENCIES_OK:
            self.skipTest("article_service requires dotenv/psycopg/kafka (run under venv)")

        with tempfile.TemporaryDirectory() as tmp:
            library_dir = os.path.join(tmp, "library")
            raw_dir = os.path.join(tmp, "raw")
            os.makedirs(raw_dir)

            url = "https://example.com/kafka-eos"
            content_hash = "sha256:feed"
            raw_html_path = raw_snapshot.save_snapshot(
                url, raw_dir, "<html>raw</html>", 200, "text/html",
                final_url=url, fetch_method="http",
            )
            value = {
                "url": url,
                "markdown": "# Kafka EOS\n\n正文段落。",
                "title": "原标",
                "author": "张三",
                "lang": "zh",
                "published_time": "2026-03-12",
                "content_hash": content_hash,
                "final_url": url,
                "raw_html_path": str(raw_html_path),
            }

            cfg = FakeCfg()
            cfg.library_dir = library_dir
            repo = FakeRepo()
            producer = FakeProducer()
            svc = ArticleService(cfg, repo, producer, generator=FakeGenerator(_CANNED))
            svc.handle(value)

            # 1) 状态机: extracting → article_generating
            status_calls = [c for c in repo.calls if c[0] == "set_status"]
            self.assertEqual(status_calls[0], ("set_status", url, "article_generating"))

            # 2) 落库 article asset 元信息
            asset_calls = [c for c in repo.calls if c[0] == "set_article_asset"]
            self.assertEqual(len(asset_calls), 1)
            _, _, article_id, article_path, ai_ver = asset_calls[0]
            self.assertEqual(article_path, f"articles/{article_id}/article.md")
            self.assertEqual(ai_ver, 1)

            # 3) 产 rag.chunk.ready
            chunk_msgs = [v for t, _, v in producer.sent if t == RAG_CHUNK_READY]
            self.assertEqual(len(chunk_msgs), 1)
            self.assertEqual(chunk_msgs[0]["url"], url)
            self.assertEqual(chunk_msgs[0]["content_hash"], content_hash)

            # 4) 磁盘 Asset 完整
            adir = Path(library_dir) / "articles" / article_id
            self.assertTrue((adir / "article.md").exists())
            self.assertTrue((adir / "metadata.json").exists())
            self.assertTrue((adir / "snapshot" / "raw.html").exists())
            self.assertTrue((adir / "snapshot" / "meta.json").exists())


if __name__ == "__main__":
    unittest.main()
