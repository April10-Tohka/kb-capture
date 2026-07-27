import unittest

from rag_pipeline.core.metadata import build_chunk_payload, content_hash, normalize_for_hash


class TestMetadata(unittest.TestCase):
    def test_content_hash_stable(self):
        self.assertEqual(
            content_hash("# Hello\n\nworld"),
            content_hash("# Hello\n\nworld"),
        )

    def test_normalize_collapses_whitespace(self):
        # 仅空白差异 → hash 相同(避免"空白变化"触发重抓)
        self.assertEqual(
            content_hash("# Hello\n\n\n world  "),
            content_hash("# Hello world"),
        )

    def test_content_hash_differs_on_content(self):
        self.assertNotEqual(
            content_hash("# Hello world"),
            content_hash("# Hello different"),
        )

    def test_build_chunk_payload_fields(self):
        c = {"chunk_index": 2, "section_path": "A > B", "text": "body"}
        p = build_chunk_payload(
            url="https://example.com/a", chunk=c, chunk_count=5,
            title="T", lang="zh", published_time="2025-01-02",
            content_hash_str="abc123",
        )
        self.assertEqual(p["url"], "https://example.com/a")
        self.assertEqual(p["chunk_index"], 2)
        self.assertEqual(p["chunk_count"], 5)
        self.assertEqual(p["title"], "T")
        self.assertEqual(p["lang"], "zh")
        self.assertEqual(p["section_path"], "A > B")
        self.assertEqual(p["content_hash"], "abc123")
        self.assertEqual(p["text"], "body")
        self.assertEqual(p["source_type"], "tech_blog")
        self.assertIn("crawl_time", p)


if __name__ == "__main__":
    unittest.main()
