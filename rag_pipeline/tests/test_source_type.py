import unittest

from rag_pipeline.core import source_type


class TestSourceType(unittest.TestCase):
    def test_x(self):
        self.assertEqual(source_type.detect_source_type("https://x.com/user/status/123"), "x")
        self.assertEqual(source_type.detect_source_type("https://twitter.com/user/status/123"), "x")

    def test_wechat(self):
        self.assertEqual(source_type.detect_source_type("https://mp.weixin.qq.com/s/abc"), "wechat")

    def test_github(self):
        self.assertEqual(source_type.detect_source_type("https://github.com/org/repo"), "github")
        self.assertEqual(source_type.detect_source_type("https://raw.githubusercontent.com/org/repo/main/README.md"), "github")

    def test_paper(self):
        self.assertEqual(source_type.detect_source_type("https://arxiv.org/abs/2401.12345"), "paper")

    def test_newsletter(self):
        self.assertEqual(source_type.detect_source_type("https://example.substack.com/p/hello"), "newsletter")

    def test_documentation(self):
        self.assertEqual(source_type.detect_source_type("https://docs.python.org/3/"), "documentation")
        self.assertEqual(source_type.detect_source_type("https://developer.mozilla.org/en-US/docs/Web"), "documentation")
        self.assertEqual(source_type.detect_source_type("https://python.readthedocs.io/"), "documentation")

    def test_blog_default(self):
        self.assertEqual(source_type.detect_source_type("https://some-tech-blog.com/post"), "blog")
        self.assertEqual(source_type.detect_source_type("https://medium.com/@user/article"), "blog")

    def test_source_types_vocab(self):
        for st in source_type.SOURCE_TYPES:
            self.assertIsInstance(st, str)


if __name__ == "__main__":
    unittest.main()
