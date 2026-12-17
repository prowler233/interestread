"""标题/摘要缺失时才按 URL 补全，且不覆盖已有字段。"""
import unittest

from src.news.parse import NewsItem
from src.service.workflow.metadata import apply_url_metadata, needs_url_metadata


def item(title, excerpt=""):
    return NewsItem(channel="feed", source="wire", title=title, source_excerpt=excerpt,
                    url="https://example.org/news")


class MetadataEnrichmentUnitTests(unittest.TestCase):
    def test_only_missing_fields_trigger_fetch_and_are_filled(self):
        complete = item("已有标题", "已有摘要")
        self.assertFalse(needs_url_metadata(complete))
        missing_summary = item("已有标题", "")
        missing_title = item("", "已有摘要")
        self.assertTrue(needs_url_metadata(missing_summary))
        self.assertTrue(needs_url_metadata(missing_title))
        page = {"title": "页面标题", "source_excerpt": "页面摘要", "content": "页面正文"}

        filled_summary = apply_url_metadata(missing_summary, page)
        self.assertEqual((filled_summary.title, filled_summary.source_excerpt),
                         ("已有标题", "页面摘要"))
        filled_title = apply_url_metadata(missing_title, page)
        self.assertEqual((filled_title.title, filled_title.source_excerpt),
                         ("页面标题", "已有摘要"))
        # 已有内容永远不会被页面内容覆盖。
        self.assertIs(apply_url_metadata(complete, page), complete)

    def test_page_content_is_excerpt_fallback_when_page_has_no_excerpt(self):
        filled = apply_url_metadata(item("已有标题", ""),
                                    {"title": "页面标题", "source_excerpt": "", "content": "正文片段"})
        self.assertEqual(filled.source_excerpt, "正文片段")
