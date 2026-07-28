import unittest

from rag_online.retrieval import fusion


class TestFusion(unittest.TestCase):
    def test_single_list_rank_decay(self):
        # 单路: 排名越靠后分数越低
        scores = fusion.reciprocal_rank_fusion([["a", "b", "c"]], k=60)
        self.assertGreater(scores["a"], scores["b"])
        self.assertGreater(scores["b"], scores["c"])

    def test_multi_list_overlap_boosted(self):
        # 两路相同: c 排第1(a路1第2/b路1第3), 融合后 c>a>b
        scores = fusion.reciprocal_rank_fusion(
            [["c", "a", "b"], ["c", "a", "b"]], k=60
        )
        self.assertGreater(scores["c"], scores["a"])
        self.assertGreater(scores["a"], scores["b"])

    def test_unique_ids_accumulate(self):
        scores = fusion.reciprocal_rank_fusion([["a"], ["b"]], k=60)
        self.assertIn("a", scores)
        self.assertIn("b", scores)

    def test_fuse_and_rank_top_n(self):
        # c 在两路都排第1, 融合后应排第一
        ranked = fusion.fuse_and_rank([["c", "a", "b"], ["c", "b", "a"]], k=60, top=2)
        self.assertEqual(len(ranked), 2)
        self.assertEqual(ranked[0], "c")

    def test_empty_lists(self):
        self.assertEqual(fusion.reciprocal_rank_fusion([], k=60), {})
        self.assertEqual(fusion.fuse_and_rank([[]], k=60, top=10), [])

    def test_k_param_effect(self):
        # k 越小, 头部权重越大; 不崩溃即可
        s1 = fusion.reciprocal_rank_fusion([["a", "b"]], k=1)
        s60 = fusion.reciprocal_rank_fusion([["a", "b"]], k=60)
        self.assertGreater(s1["a"] - s1["b"], s60["a"] - s60["b"])


if __name__ == "__main__":
    unittest.main()
