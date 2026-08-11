import unittest

from rag_pipeline.core import ulid_util


class TestUlidUtil(unittest.TestCase):
    def test_new_article_id_length(self):
        uid = ulid_util.new_article_id()
        self.assertEqual(len(uid), 26)

    def test_new_article_id_alphabet(self):
        uid = ulid_util.new_article_id()
        for c in uid:
            self.assertIn(c, ulid_util._CROCKFORD)

    def test_new_article_id_unique(self):
        ids = {ulid_util.new_article_id() for _ in range(100)}
        self.assertEqual(len(ids), 100)

    def test_is_valid_ulid_accepts_valid(self):
        uid = ulid_util.new_article_id()
        self.assertTrue(ulid_util.is_valid_ulid(uid))
        self.assertTrue(ulid_util.is_valid_ulid(uid.lower()))  # 大小写不敏感

    def test_is_valid_ulid_rejects_invalid(self):
        self.assertFalse(ulid_util.is_valid_ulid(""))
        self.assertFalse(ulid_util.is_valid_ulid("short"))
        self.assertFalse(ulid_util.is_valid_ulid("I" * 26))      # I 不在 Crockford 字母表
        self.assertFalse(ulid_util.is_valid_ulid("L" * 26))      # L 不在
        self.assertFalse(ulid_util.is_valid_ulid("O" * 26))      # O 不在
        self.assertFalse(ulid_util.is_valid_ulid("U" * 26))      # U 不在
        self.assertFalse(ulid_util.is_valid_ulid("01ARZ3NDEKTSV4RRFFQ69G5FAV!"))  # 多一字符

    def test_sortable(self):
        """ULID 时间前缀可排序: 先生成的字典序 <= 后生成的。"""
        import time
        a = ulid_util.new_article_id()
        time.sleep(0.002)  # 确保 ms 时间戳递增
        b = ulid_util.new_article_id()
        self.assertLessEqual(a, b)


if __name__ == "__main__":
    unittest.main()
