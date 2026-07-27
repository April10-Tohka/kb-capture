import unittest
from uuid import UUID

from rag_pipeline.core import chunk


class TestChunk(unittest.TestCase):
    def test_point_id_deterministic(self):
        a = chunk.make_point_id("https://example.com/a", 0)
        b = chunk.make_point_id("https://example.com/a", 0)
        self.assertEqual(a, b)

    def test_point_id_differs_per_index(self):
        a = chunk.make_point_id("https://example.com/a", 0)
        b = chunk.make_point_id("https://example.com/a", 1)
        self.assertNotEqual(a, b)

    def test_point_id_differs_per_url(self):
        a = chunk.make_point_id("https://example.com/a", 0)
        b = chunk.make_point_id("https://example.com/b", 0)
        self.assertNotEqual(a, b)

    def test_point_id_is_uuid5_with_namespace(self):
        import uuid

        p = chunk.make_point_id("https://example.com/a", 3)
        expected = uuid.uuid5(chunk.NAMESPACE_UUID, "https://example.com/a#3")
        self.assertEqual(p, expected)
        self.assertEqual(p.version, 5)
        self.assertIsInstance(p, UUID)

    def test_protect_restore_roundtrip(self):
        md = """# Title

Some text here.

```python
def f():
    # not a real header
    return 1
```

More text.
"""
        masked, blocks = chunk.protect_codeblocks(md)
        # 占位符替换了代码块
        self.assertIn("__CODEBLOCK_0__", masked)
        self.assertEqual(len(blocks), 1)
        # 还原后与原文一致
        self.assertEqual(chunk.restore_codeblocks(masked, blocks), md)

    def test_protect_multiple_blocks(self):
        md = "```js\na()\n```\ntext\n```py\nb()\n```\n"
        masked, blocks = chunk.protect_codeblocks(md)
        self.assertEqual(len(blocks), 2)
        self.assertEqual(chunk.restore_codeblocks(masked, blocks), md)

    def test_protect_placeholder_atomic_no_prefix_collision(self):
        # 10+ 个代码块时, __CODEBLOCK_1__ 不应是 __CODEBLOCK_10__ 的错误子串替换
        parts = []
        for i in range(12):
            parts.append(f"```\nblock {i}\n```\npara {i}\n")
        md = "".join(parts)
        masked, blocks = chunk.protect_codeblocks(md)
        self.assertEqual(len(blocks), 12)
        self.assertEqual(chunk.restore_codeblocks(masked, blocks), md)


if __name__ == "__main__":
    unittest.main()
