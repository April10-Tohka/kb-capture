import json
import tempfile
import unittest
from pathlib import Path

from rag_pipeline.storage import article_store


class TestArticleStore(unittest.TestCase):
    def test_create_article_dir(self):
        with tempfile.TemporaryDirectory() as d:
            aid = "01K2ABCXYZ123456789"
            ad = article_store.create_article_dir(d, aid)
            self.assertTrue(ad.is_dir())
            self.assertEqual(ad.name, aid)
            self.assertTrue((ad / "snapshot").is_dir())
            self.assertEqual(ad.parent.name, "articles")

    def test_article_dir_and_snapshot_dir(self):
        with tempfile.TemporaryDirectory() as d:
            aid = "01K2TEST"
            ad = article_store.article_dir(d, aid)
            sd = article_store.snapshot_dir(d, aid)
            self.assertEqual(ad, Path(d) / "articles" / aid)
            self.assertEqual(sd, Path(d) / "articles" / aid / "snapshot")

    def test_write_article_md(self):
        with tempfile.TemporaryDirectory() as d:
            aid = "01K2TEST"
            article_store.create_article_dir(d, aid)
            p = article_store.write_article_md(d, aid, "# Hello\nworld")
            self.assertTrue(p.exists())
            self.assertEqual(p.name, "article.md")
            self.assertEqual(p.read_text(encoding="utf-8"), "# Hello\nworld")

    def test_write_metadata_json(self):
        with tempfile.TemporaryDirectory() as d:
            aid = "01K2TEST"
            article_store.create_article_dir(d, aid)
            meta = {"schema_version": 1, "article_id": aid}
            p = article_store.write_metadata_json(d, aid, meta)
            self.assertTrue(p.exists())
            self.assertEqual(p.name, "metadata.json")
            loaded = json.loads(p.read_text(encoding="utf-8"))
            self.assertEqual(loaded["article_id"], aid)

    def test_migrate_snapshot(self):
        with tempfile.TemporaryDirectory() as d:
            # 源文件(data/raw/ 临时区)
            src_dir = Path(d) / "raw"
            src_dir.mkdir()
            src_html = src_dir / "abc123.html"
            src_meta = src_dir / "abc123.meta.json"
            src_html.write_text("<html>raw</html>", encoding="utf-8")
            src_meta.write_text('{"url":"x"}', encoding="utf-8")

            # 迁移到 article 目录
            library_dir = Path(d) / "library"
            aid = "01K2TEST"
            dst_html, dst_meta = article_store.migrate_snapshot(
                library_dir=str(library_dir), article_id=aid,
                src_raw_html=src_html, src_meta_json=src_meta,
            )

            # 目标文件存在且内容正确
            self.assertTrue(dst_html.exists())
            self.assertTrue(dst_meta.exists())
            self.assertEqual(dst_html.name, "raw.html")
            self.assertEqual(dst_meta.name, "meta.json")
            self.assertEqual(dst_html.read_text(encoding="utf-8"), "<html>raw</html>")

            # 源文件已移走(mv)
            self.assertFalse(src_html.exists())
            self.assertFalse(src_meta.exists())

    def test_write_snapshot_meta(self):
        with tempfile.TemporaryDirectory() as d:
            aid = "01K2TEST"
            article_store.create_article_dir(d, aid)
            meta = {"url": "https://x.com", "http_status": 200, "fetch_method": "http"}
            p = article_store.write_snapshot_meta(d, aid, meta)
            self.assertTrue(p.exists())
            self.assertEqual(p.parent.name, "snapshot")
            loaded = json.loads(p.read_text(encoding="utf-8"))
            self.assertEqual(loaded["fetch_method"], "http")


if __name__ == "__main__":
    unittest.main()
