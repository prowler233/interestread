"""Balanced Workflow collection: rotate sources/queries, cap per-source and per-section quotas."""
import json
import unittest
from collections import Counter
from unittest.mock import patch
from uuid import uuid4

from config.crawl_settings import CrawlSettings, NewsNowSettings, PlatformSettings, PlatformSource, RAJSettings
from config.filter_settings import FilterSettings
from config.snapshot_settings import restore_crawl_settings
from src.news.collect import collect_result
from src.news.filter import build_search_queries, keyword_outcome, search_query_tags
from src.service.workflow.pipeline import _collect_and_filter, collection_limits


SECTIONS = [
    ("新作", ["独立游戏新作"]),
    ("评价", ["独立游戏推荐"]),
    ("开发", ["独立游戏开发者访谈"]),
    ("更新", ["独立游戏版本更新"]),
    ("展会", ["Indie Game Festival"]),
]


def settings_and_topics():
    topics = [{"id": str(uuid4()), "title": "独立游戏咨询", "sections": [
        {"id": str(uuid4()), "title": title, "keywords": words}
        for title, words in SECTIONS
    ]}]
    return FilterSettings(keyword={"topics": topics, "exclude": []}), topics


def crawl_for(sources, **overrides):
    return CrawlSettings(
        _env_file=None, newsnow=NewsNowSettings(enabled=False), RAJ=RAJSettings(enabled=False),
        platforms=PlatformSettings(enabled=True, sources=sources), interval=0, concurrency=2,
        **overrides,
    )


def search_sources(count):
    return [PlatformSource(
        id=f"s{i}", name=f"Search {i}", site="example", command="search", args=["{query}"],
        fields={"title": "title", "url": "url", "source_excerpt": "source_excerpt"}, limit=30,
    ) for i in range(count)]


class BalancedCollectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_workflow_filter_path_applies_balance_and_lightweight_keyword_gate(self):
        settings, _ = settings_and_topics()
        crawl = crawl_for(search_sources(8))
        queries = await build_search_queries(crawl, settings)

        async def fake_opencli(_settings, source, *args, **kwargs):
            word = source.query.split(" OR ")[0]
            return json.dumps({"ok": True, "data": [
                {"title": f"{word} 独立游戏资讯 {i}",
                 "url": f"https://example.org/path/{source.id}/{i}",
                 "source_excerpt": "独立游戏介绍"}
                for i in range(10)
            ]}).encode()

        with patch("src.news.collect._opencli", fake_opencli):
            collection, outcomes, _ = await _collect_and_filter(
                crawl, settings, search_queries=queries, max_items=10)
        kept = [outcome for outcome in outcomes if outcome.status == "kept"]
        self.assertEqual(len(kept), 10)
        self.assertEqual(len({item.source for item in collection.items}), 5)
        self.assertEqual(len({tag for outcome in kept for tag in outcome.tags}), 5)
        self.assertEqual(collection.stop_reason, "target_reached")

    async def test_rotates_queries_caps_each_source_and_balances_every_section(self):
        settings, _ = settings_and_topics()
        crawl = crawl_for(search_sources(8))
        queries = await build_search_queries(crawl, settings)
        query_tags = search_query_tags(settings)
        limits = collection_limits(crawl, settings, 10)
        self.assertEqual(limits["source_limit"], 2)
        self.assertEqual(limits["tag_limit"], 2)
        calls = []

        async def fake_opencli(_settings, source, *args, **kwargs):
            calls.append((source.id, source.query))
            word = source.query.split(" OR ")[0]
            data = [
                {"title": f"{word} 独立游戏资讯 {i}",
                 "url": f"https://example.org/{source.id}/{len(calls)}/{i}",
                 "source_excerpt": "独立游戏介绍"}
                for i in range(10)
            ]
            return json.dumps({"ok": True, "data": data}).encode()

        with patch("src.news.collect._opencli", fake_opencli):
            result = await collect_result(
                crawl, search_queries=queries, query_tags=query_tags, max_items=10,
                outcome_of=lambda item: keyword_outcome(item, 0, settings), **limits)

        outcomes = [keyword_outcome(item, 0, settings) for item in result.items]
        tags = Counter(tag for outcome in outcomes if outcome.status == "kept" for tag in outcome.tags)
        self.assertEqual(len(result.items), 10)
        self.assertEqual(result.stop_reason, "target_reached")
        self.assertEqual(tags, {
            "独立游戏咨询 / 新作": 2, "独立游戏咨询 / 评价": 2,
            "独立游戏咨询 / 开发": 2, "独立游戏咨询 / 更新": 2,
            "独立游戏咨询 / 展会": 2,
        })
        # 每个来源只拿一个查询批次，且五个来源分别从五个小标题开始。
        self.assertEqual(Counter(source_id for source_id, _ in calls),
                         {"s0": 1, "s1": 1, "s2": 1, "s3": 1, "s4": 1})
        self.assertEqual({query for _, query in calls}, {words[0] for _, words in SECTIONS})
        self.assertEqual(set(Counter(item.source for item in result.items)), {"s0", "s1", "s2", "s3", "s4"})
        self.assertTrue(all(count == 2 for count in Counter(item.source for item in result.items).values()))

    def test_pipeline_window_defaults_to_100_and_old_scan_budget_snapshot_fields_are_ignored(self):
        crawl = crawl_for(search_sources(1))
        self.assertEqual(crawl.filter_window, 100)
        snapshot = crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}})
        snapshot["scan_budget_ratio"] = 6.0
        snapshot["min_scan_budget"] = 200
        restored = restore_crawl_settings(snapshot, crawl_for(search_sources(1)))
        self.assertEqual(restored.filter_window, 100)
        self.assertNotIn("scan_budget_ratio", restored.model_dump())
        self.assertNotIn("min_scan_budget", restored.model_dump())

    async def test_final_quota_leaves_other_categories_open(self):
        from src.news.collect import CollectionCoordinator
        coordinator = CollectionCoordinator(max_items=2, tag_limit=1, final_filter=True)
        self.assertEqual(coordinator.keep("https://example.org/one", "wire", ["热门"]), ["热门"])
        self.assertTrue(coordinator.tags_full(["热门"]))
        self.assertFalse(coordinator.tags_full(["热门", "新作"]))
        self.assertEqual(coordinator.keep("https://example.org/two", "wire", ["热门", "新作"]), ["新作"])
        self.assertTrue(coordinator.reached())

    def test_search_sources_get_more_candidate_quota_than_hotlists(self):
        sources = search_sources(1) + [
            PlatformSource(id=f"fixed{i}", name=f"Fixed {i}", site="example", command="top",
                           fields={"title": "title", "url": "url"})
            for i in range(30)
        ]
        crawl = crawl_for(sources)
        settings, _ = settings_and_topics()
        limits = collection_limits(crawl, settings, 50)
        self.assertGreater(limits["source_scan_limits"]["s0"],
                           limits["source_scan_limits"]["fixed0"])
        self.assertNotIn("scan_limit", limits)
        self.assertEqual(limits["source_limit"], 10)
        self.assertEqual(limits["tag_limit"], 10)

    def test_more_sources_do_not_force_tiny_quota_below_minimum(self):
        crawl = crawl_for(search_sources(1) + [
            PlatformSource(id=f"fixed{i}", name=f"Fixed {i}", site="example", command="top",
                           fields={"title": "title", "url": "url"})
            for i in range(117)
        ])
        settings, _ = settings_and_topics()
        limits = collection_limits(crawl, settings, 50)
        self.assertEqual(limits["source_limit"], 10)
        self.assertEqual(limits["source_scan_limits"]["fixed0"], 3)

    def test_section_quota_follows_configured_source_share(self):
        settings, _ = settings_and_topics()
        crawl = crawl_for(search_sources(5), per_source_share=0.4)
        limits = collection_limits(crawl, settings, 50)
        self.assertEqual(limits["source_limit"], 20)
        self.assertEqual(limits["tag_limit"], 20)
