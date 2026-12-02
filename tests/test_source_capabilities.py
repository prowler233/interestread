"""验证来源配置自动生成 LLM 工具，以及执行前权限复核；不调用真实来源。"""
import json
import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from pydantic import ValidationError

from config.crawl_settings import (
    CrawlSettings, NewsNowSettings, NewsNowSource, PlatformSettings, PlatformSource, RAJSettings, RAJSource,
)
from src.agent.models import ToolExecutionContext
from src.ai_client import strict_schema
from src.service.analysis_service import build_analysis_tools
from src.service.collection_service import SupplementaryCollection
from src.service.source_service import collection_capabilities, executable_crawl, snapshot_crawl
from src.tools.collection_tools import CollectArgs, CollectionTools, RefreshArgs, SearchSourceArgs


def fixture_crawl():
    return CrawlSettings(_env_file=None, newsnow=NewsNowSettings(headers={"Authorization": "fixture-secret"},
        sources=[NewsNowSource(id="hot", name="热榜")]),
        RAJ=RAJSettings(feeds=[RAJSource(id="feed", name="公开订阅", url="https://feed.example/rss", limit=5),
                              RAJSource(id="off", name="关闭订阅", url="https://off.example/rss", enabled=False)]),
        platforms=PlatformSettings(sources=[PlatformSource(id="platform", name="平台搜索", site="reddit",
            command="search", args=["{query}"], fields={"title": "title", "url": "url"})]))


def fixture_store(crawl=None, *, owner_id=None, budget=3):
    crawl = crawl or fixture_crawl()
    return SimpleNamespace(snapshot={"collection": crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}})},
        owner_id=owner_id, limits={"max_collection_calls": budget}, session_id=uuid4(),
        collection_revision=lambda: None)


class SourceCapabilityTests(unittest.IsolatedAsyncioTestCase):
    def test_new_protocol_separates_refresh_and_native_search_arguments(self):
        store = fixture_store()
        store.snapshot["collection_tool_protocol"] = "search_refresh_v2"
        tools = build_analysis_tools(None, store)
        self.assertNotIn("collect_news", tools.tools)
        self.assertIn("refresh_sources", tools.tools)
        self.assertIn("search_sources", tools.tools)
        refresh = tools.validate("refresh_sources", {"source_ids": ["hot", "feed"]})
        self.assertIsNone(refresh.keyword)
        self.assertNotIn("query", refresh.model_dump())
        self.assertEqual(tools.validate("refresh_sources", {"source_ids": ["feed"], "keyword": "  Nova  "}).keyword, "Nova")
        for name, args in (("search_sources", {"source_ids": ["feed"], "query": "Nova"}),
                           ("search_sources", {"source_ids": ["platform"], "query": "   "}),
                           ("refresh_sources", {"source_ids": ["platform"]}),
                           ("refresh_sources", {"source_ids": ["feed"], "query": "Nova"})):
            with self.subTest(name=name, args=args), self.assertRaises(ValidationError):
                tools.validate(name, args)
        args = tools.validate("search_sources", {"source_ids": ["platform"], "query": "  Nova recall  "})
        self.assertEqual(args.query, "Nova recall")
        store.owner_id = uuid4()
        self.assertNotIn("search_sources", CollectionTools(store).tools)
        self.assertIn("refresh_sources", CollectionTools(store).tools)
        for deepseek in (False, True):
            schema = strict_schema(tools.action_model(), deepseek=deepseek)
            calls = schema["properties"]["tool_calls"]["items"]["anyOf"]
            refresh = next(call for call in calls if call["properties"]["name"]["enum"] == ["refresh_sources"])
            self.assertNotIn("query", refresh["properties"]["arguments"]["properties"])

    async def test_service_rejects_wrong_operation_before_cache_or_network(self):
        store = fixture_store()
        with patch("src.service.collection_service.CrawlSettings.load", return_value=fixture_crawl()), \
             patch("src.service.collection_service.CandidateCache") as cache:
            service = SupplementaryCollection(store)
            context = ToolExecutionContext(idempotency_key="stable", tool_call_id=uuid4())
            with self.assertRaisesRegex(ValueError, "search_sources"):
                await service.refresh(RefreshArgs(source_ids=["platform"]), context)
            with self.assertRaisesRegex(ValueError, "不支持原生搜索"):
                await service.search(SearchSourceArgs(source_ids=["feed"], query="Nova"), context)
            cache.assert_not_called()

    def test_schema_automatically_contains_enabled_authorized_sources_without_secrets(self):
        store = fixture_store(owner_id=uuid4())
        tools = build_analysis_tools(None, store)
        args = tools.tools["collect_news"].arguments
        self.assertEqual(args.model_json_schema()["properties"]["source_ids"]["items"]["enum"], ["hot", "feed"])
        for denied in ("off", "platform", "https://arbitrary.example", "new-id"):
            with self.subTest(denied=denied), self.assertRaises(ValidationError):
                tools.validate("collect_news", {"source_ids": [denied], "query": "Nova"})
        tools.validate("collect_news", {"source_ids": ["feed"], "query": "Nova"})
        schema = strict_schema(tools.action_model())
        visible = json.dumps({"tools": tools.declarations(), "schema": schema}, ensure_ascii=False)
        for private in ("fixture-secret", "Authorization", "https://feed.example/rss", "{query}"):
            self.assertNotIn(private, visible)
        # 实际模型行动结构同样拒绝猜测来源，不只在执行函数中检查。
        with self.assertRaises(ValidationError):
            tools.action_model().model_validate({"tool_calls": [{"name": "collect_news", "arguments": {
                "source_ids": ["platform"], "query": "Nova"}}]})

    def test_system_sources_use_same_registry_without_separate_llm_switches(self):
        store = fixture_store()
        tools = CollectionTools(store)
        self.assertEqual(tools.tools["collect_news"].arguments.model_json_schema()["properties"]["source_ids"]["items"]["enum"],
                         ["hot", "feed", "platform"])
        capabilities = SupplementaryCollection(store).capabilities()
        self.assertEqual({c.source_id: c.supports_search for c in capabilities}, {"hot": False, "feed": False, "platform": True})

    def test_disabled_group_global_switch_empty_catalog_and_zero_budget_hide_tools(self):
        base = fixture_crawl()
        for crawl, budget in ((base.model_copy(update={"enabled": False}), 3),
                             (CrawlSettings(_env_file=None), 3), (base, 0),
                             (base.model_copy(update={"newsnow": base.newsnow.model_copy(update={"enabled": False}),
                                "RAJ": base.RAJ.model_copy(update={"enabled": False})}), 3)):
            with self.subTest(crawl=crawl.enabled, budget=budget):
                tools = build_analysis_tools(None, fixture_store(crawl, owner_id=uuid4(), budget=budget))
                self.assertNotIn("collect_news", tools.tools)
                self.assertNotIn("list_collection_sources", tools.tools)
                self.assertIn("read_news", tools.tools)

    def test_resume_schema_is_frozen_and_current_configuration_only_narrows_permissions(self):
        store = fixture_store()
        before = CollectionTools(store).declarations()
        crawl = fixture_crawl()
        current = crawl.model_copy(update={"RAJ": crawl.RAJ.model_copy(update={"feeds": [
            crawl.RAJ.feeds[0].model_copy(update={"limit": 2}),
            RAJSource(id="new", name="新来源", url="https://new.example/rss")]}),
            "platforms": crawl.platforms.model_copy(update={"enabled": False})})
        with patch("src.service.collection_service.CrawlSettings.load", return_value=current):
            service = SupplementaryCollection(store)
            self.assertEqual(CollectionTools(store).declarations(), before)
            catalog = service.catalog()["items"]
            self.assertEqual([row["source_id"] for row in catalog], ["hot", "feed"])
            self.assertEqual(next(row["limit"] for row in catalog if row["source_id"] == "feed"), 2)
        self.assertEqual(store.snapshot["collection"]["RAJ"]["feeds"][0]["limit"], 5)

    def test_source_target_or_command_change_does_not_reauthorize_old_snapshot(self):
        crawl = fixture_crawl()
        snapshot = fixture_store(crawl).snapshot["collection"]
        current = crawl.model_copy(update={
            "newsnow": crawl.newsnow.model_copy(update={"api_url": "https://new.example/api"}),
            "RAJ": crawl.RAJ.model_copy(update={"feeds": [crawl.RAJ.feeds[0].model_copy(update={"url": "https://new.example/rss"})]}),
            "platforms": crawl.platforms.model_copy(update={"sources": [crawl.platforms.sources[0].model_copy(update={"command": "other"})]})})
        self.assertEqual(collection_capabilities(executable_crawl(snapshot, current, None)), [])

    def test_environment_changes_cannot_expand_or_erase_frozen_source_schema(self):
        store = fixture_store(owner_id=uuid4())
        expected = CollectionTools(store).declarations()
        with patch.dict(os.environ, {"CRAWL_ENABLED": "false"}):
            self.assertEqual(CollectionTools(store).declarations(), expected)
            current = fixture_crawl()
            self.assertEqual(collection_capabilities(executable_crawl(store.snapshot["collection"], current, store.owner_id)), [])
        with patch.dict(os.environ, {"CRAWL_ENABLED": "invalid-boolean"}):
            self.assertEqual(CollectionTools(store).declarations(), expected)
        disabled = fixture_crawl().model_copy(update={"enabled": False})
        with patch.dict(os.environ, {"CRAWL_ENABLED": "true"}):
            self.assertEqual(collection_capabilities(snapshot_crawl(fixture_store(disabled).snapshot["collection"], None)), [])

    async def test_forged_or_revoked_source_is_rejected_before_network_and_cache_reuse(self):
        crawl = fixture_crawl()
        for owner_id, source_id, live in (
            (uuid4(), "platform", crawl),
            (None, "feed", crawl.model_copy(update={"enabled": False})),
            (None, "new", crawl)):
            with self.subTest(source_id=source_id):
                store = fixture_store(crawl, owner_id=owner_id)
                with patch("src.service.collection_service.CrawlSettings.load", return_value=live), \
                     patch("src.service.collection_service.collect_result") as network, \
                     patch("src.service.collection_service.CandidateCache") as cache:
                    with self.assertRaisesRegex(ValueError, "未授权|已关闭"):
                        await SupplementaryCollection(store).collect(CollectArgs(source_ids=[source_id], query="Nova"),
                            ToolExecutionContext(idempotency_key="stable", tool_call_id=uuid4()))
                    network.assert_not_called()
                    cache.assert_not_called()

    async def test_configuration_read_failure_never_falls_back_to_snapshot_execution(self):
        store = fixture_store()
        with patch("src.service.collection_service.CrawlSettings.load", side_effect=OSError("unavailable")), \
             patch("src.service.collection_service.collect_result") as network:
            with self.assertRaises(OSError):
                await SupplementaryCollection(store).collect(CollectArgs(source_ids=["feed"], query="Nova"),
                    ToolExecutionContext(idempotency_key="stable", tool_call_id=uuid4()))
            network.assert_not_called()
