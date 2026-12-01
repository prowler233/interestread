"""关键词采集不调用模型，并在恢复时沿用原筛选规则。"""
import os
import unittest
from unittest.mock import patch

from config.crawl_settings import CrawlSettings, PlatformSource
from config.filter_settings import FilterSettings
from config.snapshot_settings import restore_settings, snapshot_settings
from src.news.filter import build_search_queries, filter_items
from src.news.parse import NewsItem


class KeywordFilterTests(unittest.IsolatedAsyncioTestCase):
    def crawl(self):
        search = PlatformSource(id="search", name="搜索", site="example", command="search",
            args=["{query}"], fields={"title": "title", "url": "url"})
        fixed = search.model_copy(update={"id": "fixed", "query": "已有查询"})
        return CrawlSettings(_env_file=None, platforms={"sources": [search, fixed]},
                             newsnow={"enabled": False}, RAJ={"enabled": False})

    async def test_keyword_queries_and_decisions_do_not_call_model(self):
        settings = FilterSettings(_env_file=None, keyword={
            "include": ["Agent&开源, 模型 -> AI"], "exclude": ["广告"]})
        with patch("src.ai_client.AIClient", side_effect=AssertionError("采集不得调用模型")):
            queries = await build_search_queries(self.crawl(), settings)
            self.assertEqual(queries, {"search": ["(Agent 开源) OR 模型"]})
            items = [NewsItem(channel="feed", source="wire", title=title,
                              url=f"https://example.com/{index}")
                     for index, title in enumerate(("开源 AGENT 发布", "模型广告", "天气预报"))]
            outcomes = await filter_items(items, settings)
        self.assertEqual([o.status for o in outcomes], ["kept", "excluded", "excluded"])
        self.assertEqual(outcomes[0].tags, ["AI"])

    async def test_independent_categories_combined_terms_and_exclusions(self):
        settings = FilterSettings(_env_file=None, keyword={
            "include": ["Agent&开源, 模型 -> AI", "LOL，Dota -> 游戏"], "exclude": ["广告"]})
        titles = ("新模型发布", "LOL 更新", "开源 AGENT 支持 Dota", "Agent 发布", "模型广告")
        items = [NewsItem(channel="feed", source="wire", title=title,
                          url=f"https://example.com/{index}") for index, title in enumerate(titles)]
        outcomes = await filter_items(items, settings)
        self.assertEqual([o.tags for o in outcomes], [["AI"], ["游戏"], ["AI", "游戏"], [], []])
        self.assertEqual([o.status for o in outcomes], ["kept", "kept", "kept", "excluded", "excluded"])

    def test_global_match_option_is_rejected(self):
        from config.filter_settings import KeywordSettings
        for value in ("any", "all"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                KeywordSettings(match=value)

    async def test_missing_keywords_only_disable_automatic_search(self):
        errors = []
        async def report(error):
            errors.append(error)
        queries = await build_search_queries(self.crawl(), FilterSettings(_env_file=None), on_error=report)
        self.assertEqual(queries, {"search": []})
        self.assertEqual([e.source_id for e in errors], ["search"])

    def test_resume_keeps_saved_keywords_despite_current_environment(self):
        crawl = self.crawl()
        original = FilterSettings(_env_file=None, keyword={"include": ["Agent -> AI"]})
        snapshot = snapshot_settings(crawl, original)
        with patch.dict(os.environ, {"FILTER_KEYWORD__INCLUDE": '["天气"]'}):
            current = FilterSettings(_env_file=None)
            _, restored = restore_settings(snapshot, crawl, current)
        self.assertEqual(restored.keyword.include, ["Agent -> AI"])
        self.assertNotIn("ai", snapshot["filter"])
        self.assertNotIn("prompt", snapshot)

    def test_retired_ai_snapshot_is_rejected_instead_of_silently_changing_behavior(self):
        crawl = self.crawl()
        current = FilterSettings(_env_file=None)
        snapshot = snapshot_settings(crawl, current)
        snapshot["filter"]["mode"] = "ai"
        with self.assertRaisesRegex(ValueError, "已移除"):
            restore_settings(snapshot, crawl, current)
