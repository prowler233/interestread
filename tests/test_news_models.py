"""验证 Pydantic 统计模型保留解析统计口径，并为每个来源独立创建可变默认值。"""
import json
import unittest

from config.crawl_settings import RAJSource
from src.news.parse import ParseStats, parse_feed


class NewsModelTests(unittest.TestCase):
    def test_parser_statistics_and_serialization_preserve_invalid_item_accounting(self):
        source = RAJSource(id="fixture", name="Fixture", url="https://feed.example/news")
        payload = json.dumps({"version": "https://jsonfeed.org/version/1", "items": [
            {"id": "ok", "title": "Nova", "url": "https://feed.example/ok"},
            {"id": "bad", "title": "", "url": "https://feed.example/bad"},
            "not an object",
        ]}).encode()
        stats = ParseStats()
        with self.assertLogs("src.news.parse", level="WARNING"):
            items = parse_feed(source, payload, str(source.url), stats=stats)
        self.assertEqual(len(items), 1)
        self.assertEqual((stats.raw_count, stats.examined_count, stats.skipped_count), (3, 3, 2))
        self.assertEqual(dict(stats.skip_reasons), {"invalid_title": 1, "invalid_entry": 1})
        self.assertEqual([position for position, _ in stats.issues], [2, 3])
        self.assertEqual(json.loads(stats.model_dump_json())["skip_reasons"], dict(stats.skip_reasons))
        another = ParseStats()
        self.assertEqual(another.issues, [])
        self.assertEqual(dict(another.skip_reasons), {})


if __name__ == "__main__":
    unittest.main()
