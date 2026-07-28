import unittest

from rag_online.retrieval import context_builder as cb


def _chunk(point_id, url, idx, text, title="T"):
    return {
        "point_id": point_id, "url": url, "chunk_index": idx,
        "text": text, "title": title,
    }


class TestContextBuilder(unittest.TestCase):
    def test_empty(self):
        text, cited = cb.build_context([])
        self.assertEqual(text, "")
        self.assertEqual(cited, [])

    def test_single_chunk(self):
        text, cited = cb.build_context([_chunk("p1", "u1", 0, "hello")])
        self.assertIn("[1]", text)
        self.assertIn("hello", text)
        self.assertEqual(len(cited), 1)
        self.assertEqual(cited[0]["index"], 1)
        self.assertEqual(cited[0]["url"], "u1")

    def test_token_budget_truncation(self):
        # 预算只够 1 个 chunk(用字符数近似)
        chunks = [_chunk("p1", "u1", 0, "a" * 50), _chunk("p2", "u2", 0, "b" * 50)]
        text, cited = cb.build_context(chunks, token_budget=60)
        self.assertEqual(len(cited), 1)
        self.assertEqual(cited[0]["point_id"], "p1")  # 第一个被选中

    def test_same_url_adjacent_merged(self):
        # 同 url chunk_index 0,1 相邻 → 合并成一段
        chunks = [
            _chunk("p1", "u1", 0, "part1"),
            _chunk("p2", "u1", 1, "part2"),
        ]
        text, cited = cb.build_context(chunks, token_budget=10000)
        self.assertEqual(len(cited), 1)  # 合并为 1 段
        self.assertIn("part1", text)
        self.assertIn("part2", text)

    def test_same_url_non_adjacent_not_merged(self):
        # 同 url chunk_index 0,2 不相邻 → 不合并, 2 段
        chunks = [
            _chunk("p1", "u1", 0, "part1"),
            _chunk("p2", "u1", 2, "part3"),
        ]
        text, cited = cb.build_context(chunks, token_budget=10000)
        self.assertEqual(len(cited), 2)

    def test_multi_url_numbering_order(self):
        # 编号按 rerank 顺序(首次出现)
        chunks = [
            _chunk("p1", "u1", 0, "a"),
            _chunk("p2", "u2", 0, "b"),
            _chunk("p3", "u1", 1, "c"),  # 与 p1 相邻, 合并到 u1
        ]
        text, cited = cb.build_context(chunks, token_budget=10000)
        # u1 首次出现(第0位) → [1], u2 → [2]
        self.assertEqual(cited[0]["url"], "u1")
        self.assertEqual(cited[0]["index"], 1)
        self.assertEqual(cited[1]["url"], "u2")
        self.assertEqual(cited[1]["index"], 2)
        self.assertIn("[1]", text)
        self.assertIn("[2]", text)

    def test_custom_token_counter(self):
        calls = []

        def counter(s):
            calls.append(s)
            return len(s) // 2

        cb.build_context([_chunk("p1", "u1", 0, "hello")], token_budget=10, token_counter=counter)
        self.assertTrue(len(calls) >= 1)  # 计数器被调用


if __name__ == "__main__":
    unittest.main()
