"""Search results still pass a lightweight title/summary keyword gate and keep query categories."""
import json
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4
from sqlalchemy import select
from src.db.tables import news_items
from config.snapshot_settings import snapshot_settings
from src.service.run_service import submit_run
import httpx
from config.crawl_settings import CrawlSettings, PlatformSource
from config.filter_settings import FilterSettings
from src.news.filter import build_search_queries, search_query_tags
from src.news.relevance import keyword_matches
from src.news.parse import NewsItem
from src.service.workflow.pipeline import _collect_and_filter, run_pipeline
from test_accounts import AccountDatabaseFixture


def configuration():
    source = PlatformSource(id="search", name="Search", site="example", command="search",
                            args=["{query}"], fields={"title": "title", "url": "url"})
    crawl = CrawlSettings(_env_file=None, platforms={"sources": [source]},
                         newsnow={"enabled": False}, RAJ={"enabled": False}, interval=0)
    settings = FilterSettings(keyword={"include": ["agent -> AI", "gpu -> Hardware"], "exclude": ["advertisement"]})
    return crawl, settings


async def response(settings, source):
    return json.dumps({"ok": True, "data": [{"title": "agent gpu release",
                                             "url": "https://example.org/shared"}]}).encode()


class SearchResultTests(unittest.IsolatedAsyncioTestCase):
    async def test_search_result_still_needs_keyword_hit_and_keeps_category(self):
        crawl, settings = configuration()
        queries = await build_search_queries(crawl, settings)
        with patch("src.news.collect._opencli", side_effect=response):
            collection, outcomes, _ = await _collect_and_filter(crawl, settings, search_queries=queries, max_items=10)
        self.assertEqual([o.status for o in outcomes], ["kept", "kept"])
        self.assertEqual([o.tags for o in outcomes], [["AI"], ["Hardware"]])
        self.assertTrue(all(o.reason == "符合关键词规则" for o in outcomes))
        self.assertEqual(collection.unique_url_count, 1)

    async def test_search_result_without_keyword_hit_is_excluded_not_kept_by_query(self):
        crawl, settings = configuration()
        async def results(*args):
            return json.dumps({"ok": True, "data": [
                {"title": "Release announcement", "url": "https://example.org/no-hit"}]}).encode()
        with patch("src.news.collect._opencli", side_effect=results):
            collection, outcomes, _ = await _collect_and_filter(
                crawl, settings, search_queries={"search": ["agent"]}, max_items=10)
        self.assertEqual([o.status for o in outcomes], ["excluded"])
        self.assertEqual(outcomes[0].reason, "搜索命中但标题和摘要未匹配关键词")
        self.assertEqual(collection.unique_url_count, 1)

    async def test_search_categories_follow_origin_query_and_do_not_leak(self):
        crawl, settings = configuration()
        async def results(settings_arg, source):
            title = "agent release" if source.query == "agent" else "agent release"
            return json.dumps({"ok": True, "data": [
                {"title": title, "url": "https://example.org/" + source.query}]}).encode()
        with patch("src.news.collect._opencli", side_effect=results):
            _, outcomes, _ = await _collect_and_filter(
                crawl, settings, search_queries=await build_search_queries(crawl, settings), max_items=10)
        # 同一个 agent 标题由 gpu 查询返回时不能冒充 Hardware 分类。
        self.assertIn(("kept", ["AI"]), [(o.status, o.tags) for o in outcomes])
        self.assertIn(("excluded", []), [(o.status, o.tags) for o in outcomes])

    async def test_exclusions_still_apply_and_do_not_consume_target(self):
        crawl, settings = configuration()
        async def results(*args):
            return json.dumps({"ok": True, "data": [
                {"title": "advertisement", "url": "https://example.org/ad"},
                {"title": "agent release", "url": "https://example.org/kept"}]}).encode()
        with patch("src.news.collect._opencli", side_effect=results):
            collection, outcomes, _ = await _collect_and_filter(crawl, settings,
                search_queries={"search": ["agent"]}, max_items=1)
        self.assertEqual([o.status for o in outcomes], ["excluded", "kept"])
        self.assertEqual(outcomes[0].reason, "命中排除关键词")
        self.assertEqual(collection.max_items_limited_count, 0)

    async def test_fixed_search_query_is_also_retained_after_keyword_hit(self):
        crawl, settings = configuration()
        crawl.platforms.sources[0].query = "agent"
        with patch("src.news.collect._opencli", side_effect=response):
            _, outcomes, _ = await _collect_and_filter(crawl, settings, search_queries={})
        self.assertEqual(outcomes[0].status, "kept")

    async def test_unsafe_search_url_is_still_rejected(self):
        from src.news.filter import filter_items
        _, settings = configuration()
        item = NewsItem(channel="opencli", source="search", title="agent", url="http://localhost/private",
                        search_query="agent", search_tags=["AI"])
        outcome = (await filter_items([item], settings))[0]
        self.assertEqual(outcome.status, "excluded")
        self.assertEqual(outcome.reason, "URL 安全校验未通过")

    async def test_long_chinese_phrase_accepts_partial_keyword_overlap_only(self):
        section_id = str(uuid4())
        topic = {"topics": [{"id": str(uuid4()), "title": "游戏", "sections": [{
            "id": section_id, "title": "新作", "keywords": ["独立游戏新作", "独立游戏发售"]}]}]}
        settings = FilterSettings(keyword=topic)
        good = NewsItem(channel="opencli", source="search", title="今年值得关注的独立游戏",
                        url="https://example.org/good", search_query="独立游戏新作", search_tags=[section_id])
        from src.news.filter import keyword_outcome
        result = keyword_outcome(good, 0, settings)
        self.assertEqual(result.status, "kept")
        self.assertEqual(result.tags, ["游戏 / 新作"])
        junk = good.model_copy(update={"title": "动感新势力 动感新时代", "url": "https://example.org/junk"})
        self.assertEqual(keyword_outcome(junk, 0, settings).status, "excluded")
        ascii_junk = good.model_copy(update={
            "title": "github.com-chinese-independent-developer",
            "source_excerpt": "independent developer", "url": "https://example.org/ascii"})
        self.assertFalse(keyword_matches("Independent Games Festival",
                                         "github.com-chinese-independent-developer"))
        # 只命中长关键词里的一个常见词（Steam）不算命中整个关键词。
        self.assertFalse(keyword_matches("Steam 新品节", "这是Steam史上最大的危机"))
        self.assertTrue(keyword_matches("Steam 新品节", "Steam新品节取消，V社撑不住了？"))

    async def test_search_fuzzy_match_does_not_bypass_exclude(self):
        crawl, settings = configuration()
        async def results(*args):
            return json.dumps({"ok": True, "data": [
                {"title": "agent advertisement", "url": "https://example.org/ad"}]}).encode()
        with patch("src.news.collect._opencli", side_effect=results):
            _, outcomes, _ = await _collect_and_filter(
                crawl, settings, search_queries={"search": ["agent"]}, max_items=10)
        self.assertEqual(outcomes[0].status, "excluded")
        self.assertEqual(outcomes[0].reason, "命中排除关键词")

    def test_split_queries_keep_each_category(self):
        _, settings = configuration()
        settings.search_max_terms = 1
        settings.keyword.include = ["agent, model -> AI", "agent -> Shared"]
        self.assertEqual(search_query_tags(settings), {"agent": ["AI", "Shared"], "model": ["AI"]})

    def test_source_rotation_uses_later_queries_inside_each_section(self):
        from src.news.collect import _rotate_queries
        tags = {"a": ["S1"], "b": ["S1"], "c": ["S2"], "d": ["S2"]}
        queries = list(tags)
        self.assertEqual([_rotate_queries(queries, tags, position)[0] for position in range(8)],
                         ["a", "c", "b", "d", "a", "c", "b", "d"])


class SearchResultStorageTests(AccountDatabaseFixture):
    async def test_search_provenance_does_not_become_unknown_database_columns(self):
        crawl, settings = configuration()
        with patch("src.news.collect._opencli", side_effect=response):
            result = await run_pipeline(crawl, settings, session_factory=self.sessions,
                                        transport=httpx.MockTransport(lambda request: httpx.Response(200)))
        self.assertEqual(result.summary["filter"]["kept"], 2)
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items))).mappings().all()
        self.assertEqual(len(rows), 1)
        self.assertEqual(set(rows[0]["tags"]), {"AI", "Hardware"})

    async def test_personal_streaming_merges_search_categories_after_keyword_hit(self):
        crawl, settings = configuration()
        owner = UUID((await self.register("searcher"))["id"])
        snapshot = snapshot_settings(crawl, settings)
        snapshot["execution"] = {"task_type": "workflow", "resolved_mode": "workflow"}
        snapshot["max_items"] = 10
        run = await submit_run(self.sessions, snapshot, owner_id=owner)
        # Source authorization is covered separately; supply this test's frozen source.
        with patch("src.service.source_service.executable_crawl", return_value=crawl), \
             patch("src.news.collect._opencli", side_effect=response):
            result = await run_pipeline(crawl, settings, run_id=run, session_factory=self.sessions,
                                        prepared_snapshot=snapshot, staged=True)
        self.assertEqual(result.summary["filter"]["kept"], 1)
        async with self.sessions() as session:
            row = (await session.execute(select(news_items).where(news_items.c.owner_id == owner))).mappings().one()
        self.assertEqual(set(row["tags"]), {"AI", "Hardware"})
