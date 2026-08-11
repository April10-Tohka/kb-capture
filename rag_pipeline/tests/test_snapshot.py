import json
import tempfile
import unittest
from pathlib import Path

from rag_pipeline.storage import raw_snapshot


class TestSnapshot(unittest.TestCase):
    def test_prefix_is_16_hex(self):
        p = raw_snapshot.snapshot_prefix("https://example.com/a")
        self.assertEqual(len(p), 16)
        self.assertRegex(p, r"^[0-9a-f]{16}$")

    def test_prefix_stable(self):
        self.assertEqual(
            raw_snapshot.snapshot_prefix("https://example.com/a"),
            raw_snapshot.snapshot_prefix("https://example.com/a"),
        )

    def test_prefix_differs_per_url(self):
        self.assertNotEqual(
            raw_snapshot.snapshot_prefix("https://example.com/a"),
            raw_snapshot.snapshot_prefix("https://example.com/b"),
        )

    def test_save_load_roundtrip(self):
        with tempfile.TemporaryDirectory() as d:
            url = "https://example.com/post/123"
            hp = raw_snapshot.save_snapshot(
                url, d, "<html>x</html>", 200, "text/html",
                final_url="https://example.com/post/123", fetch_method="http",
            )
            self.assertTrue(hp.exists())
            self.assertEqual(hp.suffix, ".html")
            # meta 文件成对
            mp = raw_snapshot.meta_path(url, d)
            self.assertTrue(mp.exists())
            meta = json.loads(mp.read_text(encoding="utf-8"))
            self.assertEqual(meta["url"], url)
            self.assertEqual(meta["http_status"], 200)
            self.assertEqual(meta["final_url"], url)
            self.assertEqual(meta["fetch_method"], "http")
            self.assertIn("content_length", meta)
            self.assertIn("fetched_at", meta)
            self.assertEqual(meta["raw_file"], hp.name)
            # 读回
            html, meta2 = raw_snapshot.load_snapshot(str(hp))
            self.assertEqual(html, "<html>x</html>")
            self.assertEqual(meta2["http_status"], 200)

    def test_paths_consistent(self):
        url = "https://example.com/a"
        d = "./data/raw"
        self.assertEqual(raw_snapshot.html_path(url, d).name, f"{raw_snapshot.snapshot_prefix(url)}.html")
        self.assertEqual(raw_snapshot.meta_path(url, d).name, f"{raw_snapshot.snapshot_prefix(url)}.meta.json")


if __name__ == "__main__":
    unittest.main()
