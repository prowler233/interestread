"""正常排除与空结果不计入处理错误；真实来源失败仍会上报。"""
import asyncio
import json
import unittest
from unittest.mock import patch

from config.crawl_settings import CrawlSettings, PlatformSource
from config.filter_settings import FilterSettings
from src.news.collect import _collect_source
from src.news.parse import NewsItem
from src.service.workflow.pipeline import _collect_and_filter


def search_source():
    return PlatformSource(
        id="search", name="Search", site="example", command="search", args=["{query}"],
        fields={"title": "title", "url": "url"}, query="agent",
    )


def crawl():
    return CrawlSettings(_env_file=None, platforms={"sources": [search_source()]},
                         newsnow={"enabled": False}, RAJ={"enabled": False}, interval=0)


class FilteredItemsAreNotErrorsTests(unittest.IsolatedAsyncioTestCase):
    async def test_items_skipped_by_parser_are_counted_but_not_reported_as_errors(self):
        errors = []

        async def report(error):
            errors.append(error)

        payload = {"ok": True, "data": [
            {"title": "agent release", "url": "https://example.org/good"},
            {"title": "", "url": "https://example.org/missing-title"},
        ]}
        with patch("src.news.collect._opencli", return_value=json.dumps(payload).encode()):
            result = await _collect_source(None, crawl(), search_source(), asyncio.Lock(), report)
        self.assertEqual([item.title for item in result.items], ["agent release"])
        self.assertEqual(result.summary.status, "success")
        self.assertEqual(result.summary.skipped_count, 1)
        self.assertEqual(errors, [])

    async def test_source_with_only_filtered_items_is_empty_not_failed(self):
        errors = []

        async def report(error):
            errors.append(error)

        payload = {"ok": True, "data": [{"title": "", "url": "https://example.org/missing-title"}]}
        with patch("src.news.collect._opencli", return_value=json.dumps(payload).encode()):
            result = await _collect_source(None, crawl(), search_source(), asyncio.Lock(), report)
        self.assertEqual(result.items, [])
        self.assertIsNone(result.failure)
        self.assertEqual(result.summary.status, "empty")
        self.assertEqual(result.summary.skipped_count, 1)
        self.assertEqual(errors, [])

    async def test_unsafe_url_is_excluded_without_processing_error(self):
        errors = []

        async def report(error):
            errors.append(error)

        async def results(*args):
            return json.dumps({"ok": True, "data": [
                {"title": "agent private", "url": "http://localhost/private"},
                {"title": "agent public", "url": "https://example.org/good"},
            ]}).encode()
        with patch("src.news.collect._opencli", side_effect=results):
            _, outcomes, _ = await _collect_and_filter(
                crawl(), FilterSettings(keyword={"include": ["agent -> AI"]}),
                search_queries={"search": ["agent"]}, max_items=10, on_error=report)
        self.assertEqual([o.status for o in outcomes], ["excluded", "kept"])
        self.assertEqual(outcomes[0].reason, "URL 安全校验未通过")
        self.assertEqual(errors, [])
