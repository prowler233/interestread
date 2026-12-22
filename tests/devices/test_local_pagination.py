"""本机 OpenCLI 搜索分页：原生 page/offset 参数；不支持分页时首轮一次性 limit。"""
import json
import unittest
from unittest.mock import patch

from src.devices import local_worker
from src.sources.mapping import OPENCLI_MAPPINGS


def spec(*options):
    return {"site": "a", "name": "search", "access": "read", "browser": False,
            "positionals": [{"name": "keyword"}],
            "command_options": [{"name": name, "required": False} for name in options]}


def payload():
    return json.dumps({"ok": True, "data": [
        {"title": "结果", "url": "https://example.org/a"}]})


class LocalSearchPaginationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.dict(OPENCLI_MAPPINGS, {
            "a": {"fields": {"title": "title", "url": "url"}},
        }))

    async def run_search(self, run_spec, task):
        with patch.object(local_worker, "_run_opencli",
                          side_effect=[json.dumps(run_spec), payload()]) as run:
            items = await local_worker.execute(None, ["a search"], task,
                                               login_status="public")
        return items, run

    async def test_native_page_option_requests_page_and_page_size(self):
        items, run = await self.run_search(
            spec("limit", "page"),
            {"capability": "a search", "query": "关键词", "limit": 15,
             "cursor": {"page": 1, "page_size": 5, "limit": 15}})
        self.assertEqual(len(items), 1)
        self.assertEqual(run.await_args.args[1:],
                         ("a", "search", "关键词", "--page", "2", "--limit", "5", "-f", "json"))

    async def test_native_offset_option_uses_zero_based_page_offset(self):
        _, run = await self.run_search(
            spec("limit", "offset"),
            {"capability": "a search", "query": "关键词", "limit": 15,
             "cursor": {"page": 2, "page_size": 5, "limit": 15}})
        self.assertEqual(run.await_args.args[1:],
                         ("a", "search", "关键词", "--offset", "10", "--limit", "5", "-f", "json"))

    async def test_non_paginated_page_zero_fetches_fallback_limit(self):
        _, run = await self.run_search(
            spec("limit"),
            {"capability": "a search", "query": "关键词", "limit": 15,
             "cursor": {"page": 0, "page_size": 5, "limit": 15}})
        self.assertEqual(run.await_args.args[1:],
                         ("a", "search", "关键词", "--limit", "15", "-f", "json"))

    async def test_non_paginated_later_pages_do_not_repeat_search(self):
        with patch.object(local_worker, "_run_opencli", return_value=json.dumps(spec("limit"))) as run:
            items = await local_worker.execute(
                None, ["a search"],
                {"capability": "a search", "query": "关键词", "limit": 15,
                 "cursor": {"page": 1, "page_size": 5, "limit": 15}},
                login_status="public")
        self.assertEqual(items, [])
        self.assertEqual(run.call_count, 1)  # 只查询了 --help 能力信息，没有再次站内搜索。
