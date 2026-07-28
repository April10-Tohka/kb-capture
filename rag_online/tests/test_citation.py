import unittest

from rag_online.generation import citation


class TestCitation(unittest.TestCase):
    def test_empty_answer(self):
        self.assertEqual(citation.map_citations("", []), [])

    def test_no_citations_in_answer(self):
        segs = [{"index": 1, "url": "u1", "title": "t1"}]
        self.assertEqual(citation.map_citations("无引用的答案", segs), [])

    def test_single_citation(self):
        segs = [{"index": 1, "url": "u1", "title": "t1"}]
        result = citation.map_citations("内容[1]", segs)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["index"], 1)
        self.assertEqual(result[0]["url"], "u1")

    def test_multiple_dedup_sorted(self):
        segs = [
            {"index": 1, "url": "u1", "title": "t1"},
            {"index": 2, "url": "u2", "title": "t2"},
            {"index": 3, "url": "u3", "title": "t3"},
        ]
        # [2] 出现两次, 去重; [3] 未出现不返回; 顺序按编号升序
        result = citation.map_citations("a[2] b[1] c[2]", segs)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]["index"], 1)
        self.assertEqual(result[1]["index"], 2)

    def test_unknown_index_skipped(self):
        segs = [{"index": 1, "url": "u1", "title": "t1"}]
        # [99] 不在 segs 中, 跳过
        result = citation.map_citations("内容[1][99]", segs)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["index"], 1)

    def test_double_digit_index(self):
        segs = [{"index": 12, "url": "u12", "title": "t12"}]
        result = citation.map_citations("内容[12]", segs)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["index"], 12)


if __name__ == "__main__":
    unittest.main()
