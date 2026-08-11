import unittest

from rag_pipeline.core import article
from rag_pipeline.core.article import (
    ArticleGenerator,
    ArticleInput,
    CATEGORIES,
    KnowledgeArticle,
    build_article_prompt,
    normalize_category,
)


class _FakeGenerator(ArticleGenerator):
    """覆写 _call_llm, 免真实 Gemini 调用, 返回注入的 dict。"""

    def __init__(self, canned: dict):
        super().__init__(api_key="fake")
        self._canned = canned

    def _call_llm(self, prompt: str) -> dict:  # noqa: D401
        return self._canned


class TestCategories(unittest.TestCase):
    def test_categories_vocab(self):
        self.assertIn("other", CATEGORIES)
        # docs/temp.md §8 定义的 16 个受控值
        expected = {
            "database", "distributed-system", "programming-language", "operating-system",
            "network", "system-design", "kubernetes", "cloud-native", "devops", "ai",
            "machine-learning", "security", "frontend", "backend", "software-engineering",
            "other",
        }
        self.assertEqual(set(CATEGORIES), expected)
        for c in CATEGORIES:
            self.assertIsInstance(c, str)

    def test_normalize_category_known(self):
        self.assertEqual(normalize_category("ai"), "ai")
        self.assertEqual(normalize_category("distributed-system"), "distributed-system")

    def test_normalize_category_unknown_falls_back(self):
        self.assertEqual(normalize_category("rocket-science"), "other")
        self.assertEqual(normalize_category(None), "other")
        self.assertEqual(normalize_category(""), "other")
        self.assertEqual(normalize_category("AI"), "other")  # 大小写敏感, 不在词表


class TestKnowledgeArticle(unittest.TestCase):
    def test_from_dict_normalizes(self):
        ka = KnowledgeArticle.from_dict({
            "title": "  Kafka Exactly Once  ",
            "summary": " 介绍 EOS 原理 ",
            "category": "not-a-real-cat",
            "tags": [" kafka ", "kafka", "", "transaction", "transaction"],
            "concepts": ["idempotent-producer", "idempotent-producer", None, "consumer-offset"],
            "knowledge_notes": " 笔记 ",
        })
        self.assertEqual(ka.title, "Kafka Exactly Once")
        self.assertEqual(ka.summary, "介绍 EOS 原理")
        self.assertEqual(ka.category, "other")  # 非法 category 回退
        self.assertEqual(ka.tags, ["kafka", "transaction"])  # 去空白+去重(大小写敏感, 模型控 casing)
        self.assertEqual(ka.concepts, ["idempotent-producer", "consumer-offset"])  # 去重+丢 None
        self.assertEqual(ka.knowledge_notes, "笔记")

    def test_from_dict_empty_becomes_empty(self):
        ka = KnowledgeArticle.from_dict({})
        self.assertEqual(ka.title, "")
        self.assertEqual(ka.summary, "")
        self.assertEqual(ka.category, "other")
        self.assertEqual(ka.tags, [])
        self.assertEqual(ka.concepts, [])
        self.assertEqual(ka.knowledge_notes, "")

    def test_ai_block(self):
        ka = KnowledgeArticle.from_dict({
            "title": "t", "summary": "s", "category": "ai",
            "tags": ["x"], "concepts": ["y"], "knowledge_notes": "n",
        })
        block = ka.ai_block("gemini-2.5-flash")
        self.assertEqual(block, {
            "summary": "s", "category": "ai", "tags": ["x"],
            "concepts": ["y"], "model": "gemini-2.5-flash",
        })


class TestBuildPrompt(unittest.TestCase):
    def test_prompt_contains_input_and_categories(self):
        inp = ArticleInput(
            url="https://example.com/a",
            content="# Hello\n\nworld",
            title="Hello",
            author="Alice",
            published_at="2026-03-12",
            language="zh",
        )
        p = build_article_prompt(inp)
        self.assertIn("https://example.com/a", p)
        self.assertIn("# Hello", p)
        self.assertIn("Alice", p)
        self.assertIn("2026-03-12", p)
        self.assertIn("distributed-system", p)  # 受控词表之一
        self.assertIn("knowledge_notes", p)
        # 强制边界: 不得伪装作者原文
        self.assertIn("严禁", p)


class TestArticleGenerator(unittest.TestCase):
    def test_generate_maps_fields(self):
        canned = {
            "title": "深入理解 Kafka EOS",
            "summary": "介绍幂等 Producer 与事务。",
            "category": "distributed-system",
            "tags": ["kafka", "exactly-once", "transaction"],
            "concepts": ["idempotent-producer", "transaction-coordinator"],
            "knowledge_notes": "## 核心原理\n...",
        }
        gen = _FakeGenerator(canned)
        ka = gen.generate(ArticleInput(url="https://x.com", content="body"))
        self.assertIsInstance(ka, KnowledgeArticle)
        self.assertEqual(ka.title, "深入理解 Kafka EOS")
        self.assertEqual(ka.category, "distributed-system")
        self.assertEqual(ka.tags, ["kafka", "exactly-once", "transaction"])
        self.assertEqual(ka.concepts, ["idempotent-producer", "transaction-coordinator"])

    def test_generate_title_fallback(self):
        canned = {
            "title": "",  # 模型偶发空标题
            "summary": "s",
            "category": "other",
            "tags": ["t"],
            "concepts": ["c"],
            "knowledge_notes": "n",
        }
        gen = _FakeGenerator(canned)
        ka = gen.generate(ArticleInput(url="https://x.com", content="b", title="原始标题"))
        self.assertEqual(ka.title, "原始标题")

    def test_generate_invalid_api_key(self):
        with self.assertRaises(ValueError):
            ArticleGenerator(api_key="")

    def test_generate_uses_input_title_when_model_empty(self):
        canned = {
            "title": "   ",  # 纯空白
            "summary": "s", "category": "ai", "tags": [], "concepts": [], "knowledge_notes": "n",
        }
        gen = _FakeGenerator(canned)
        ka = gen.generate(ArticleInput(url="u", content="c", title="T"))
        self.assertEqual(ka.title, "T")


if __name__ == "__main__":
    unittest.main()
