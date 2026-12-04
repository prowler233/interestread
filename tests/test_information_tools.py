"""用模拟来源和真实任务/会话验证刷新、平台搜索及共享预算。"""
import asyncio
import json
from uuid import UUID
from unittest import TestCase
from unittest.mock import patch

import httpx
from sqlalchemy import select

from config.agent_settings import AgentSettings
from config.crawl_settings import CrawlSettings, NewsNowSettings, NewsNowSource, PlatformSettings, PlatformSource, RAJSettings, RAJSource
from src.agent.hooks import HookRegistry
from src.agent.models import AgentAction
from src.ai_client import AISettings
from src.db.analysis_store import AnalysisStore
from src.db.candidate_cache import CandidateCache
from src.db.tables import analysis_sessions, analysis_tool_calls
from src.news.collect import collect_result
from src.news.enrich import item_identity
from src.news.parse import NewsItem
from src.service.run_service import require_run, resume_run, submit_run
from src.worker import execute_run
from test_accounts import AccountDatabaseFixture
from test_agent_loop import ScriptedModel


class DeliveryTests(TestCase):
    def test_clipped_result_preserves_a_usable_page_and_continuation(self):
        from src.agent.loop import bounded_result
        from src.tools.news_tools import align_delivery
        items = [{"news_item_id": str(i), "url": "https://example.org/" + str(i),
                  "content": "文" * 1000} for i in range(20)]
        result = bounded_result({"items": items, "has_more": False, "limit": 20, "offset": 20,
            "statistics": {"matched_count": 20, "returned_count": 20}}, 1000, align_delivery)
        count = len(result["items"])
        self.assertTrue(0 < count < 20)
        self.assertEqual((result["limit"], result["offset"]), (count, 20))
        self.assertEqual(result["statistics"], {"matched_count": 20, "returned_count": count})
        self.assertTrue(result["has_more"])
        page = bounded_result({**items[0], "has_more": False, "offset": 400, "content_length": 1400},
            1000, align_delivery)
        self.assertTrue(page["has_more"])
        self.assertLess(page["offset"] + len(page["content"]), page["content_length"])


class InformationToolsTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.user_id = UUID((await self.register())["id"])
        self.crawl = CrawlSettings(_env_file=None, interval=0,
            newsnow=NewsNowSettings(api_url="https://hot.example/api", sources=[NewsNowSource(id="hot", name="热榜")]),
            RAJ=RAJSettings(feeds=[RAJSource(id="feed", name="订阅", url="https://feed.example/rss")]),
            platforms=PlatformSettings(sources=[PlatformSource(id="platform", name="平台", site="reddit", command="search",
                args=["{query}"], fields={"title": "title", "url": "url", "content": "body"})]))
        self.requests = []
        self.queries = []
        self.enterContext(patch("src.service.collection_service.CrawlSettings.load", return_value=self.crawl))
        self.enterContext(patch("src.service.collection_service.collect_result", self.collect))
        self.enterContext(patch("src.news.collect._opencli", self.opencli))

    def snapshot(self, **limits):
        return {"execution": {"task_type": "agent", "resolved_mode": "agent"}, "analysis": {
            "question": "调查近期信息", "prompt": "fixture", "collection_tool_protocol": "search_refresh_v2",
            "ai": AISettings(provider="zhipu", models=["fixture"], max_tokens=512).model_dump(
                mode="json", exclude={"url", "api_key"}),
            "limits": AgentSettings(_env_file=None, runtime=limits).effective_limits(),
            "collection": self.crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}})}}

    def response(self, request):
        self.requests.append(request.url)
        if request.url.host == "hot.example":
            return httpx.Response(200, json={"status": "success", "items": [{
                "id": "hot", "title": "今日热议", "url": "https://news.example/hot"}]})
        return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": [
            {"id": "battery", "title": "Battery notice", "url": "https://news.example/battery",
             "content_text": "Battery replacement announced."},
            {"id": "sport", "title": "Sports news", "url": "https://news.example/sport", "content_text": "Sports update."}]})

    async def collect(self, settings, **kwargs):
        kwargs.pop("transport", None)
        return await collect_result(settings, transport=httpx.MockTransport(self.response), **kwargs)

    async def opencli(self, settings, source):
        self.queries.append(source.query)
        return json.dumps({"ok": True, "data": [{"title": "电动汽车提价后的讨论", "url": "https://forum.example/post",
            "body": "消费者关心购车补贴与售后服务。"}]}, ensure_ascii=False).encode()

    def action(self, name, **arguments):
        return AgentAction(tool_calls=[{"name": name, "arguments": arguments}])

    def final(self, item, owner_id):
        return AgentAction(final={"summary": item.title, "findings": [{"text": item.title, "citations": [{
            "news_item_id": str(item_identity(item, owner_id)), "quote": item.content}]}], "limitations": []})

    async def tool_rows(self, run):
        async with self.sessions() as session:
            return (await session.execute(select(analysis_tool_calls).join(analysis_sessions).where(
                analysis_sessions.c.run_id == run).order_by(analysis_tool_calls.c.position,
                    analysis_tool_calls.c.started_at))).mappings().all()

    async def test_candidate_batch_limit_keeps_unreturned_items_searchable(self):
        """批次限制只约束交付，未返回正文候选仍可检索，无需重复联网采集。"""
        item = NewsItem(channel="feed", source="feed", title="Battery notice",
                       url="https://news.example/battery", content="Battery replacement announced.")
        snapshot = self.snapshot(candidate_batch_size=1)
        snapshot["analysis"]["news_search_protocol"] = "terms_v2"
        run = await submit_run(self.sessions, snapshot, owner_id=self.user_id)
        model = ScriptedModel(
            self.action("refresh_sources", source_ids=["feed", "hot"]),
            self.action("search_news", query="Battery", limit=10),
            self.final(item, self.user_id))
        await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run, owner_id=self.user_id))["status"], "success")
        rows = {row["name"]: row for row in await self.tool_rows(run)}
        refresh, search = rows["refresh_sources"]["result"], rows["search_news"]["result"]
        self.assertEqual(refresh["statistics"], {"fetched_count": 3, "matched_count": 3, "returned_count": 1})
        self.assertTrue(refresh["has_more"])
        self.assertEqual(len(search["items"]), 1)
        self.assertEqual(search["items"][0]["content"], item.content)
        self.assertEqual(search["limit"], 1)
        self.assertEqual(len(self.requests), 2)

    async def test_refresh_to_report_with_offline_cache_after_screening(self):
        """实际解析 Feed，离线后从证据快照取正文，仅将引用的样本写入观察和图表。"""
        from src.db.tables import collection_observations
        from src.service.analysis_service import analysis_result
        from test_visualizations import ResolvingModel

        snapshot = self.snapshot(token_budget=500000)
        snapshot["analysis"].update(screening_protocol="relevance_v1", news_search_protocol="terms_v2",
            presentation_protocol="evidence_views_v1", conclusion_protocol="brief_v1")
        run = await submit_run(self.sessions, snapshot, owner_id=self.user_id)
        ids = [str(item_identity(NewsItem(channel="feed", source="feed", title=title,
            url="https://news.example/" + slug), self.user_id)) for title, slug in (
                ("Battery notice", "battery"), ("Sports news", "sport"))]
        hooks = HookRegistry()
        @hooks.on("after_tool")
        async def disconnect(event):
            if event.data["name"] == "screen_news":
                self.enterContext(patch.object(CandidateCache, "_call", side_effect=ConnectionError("缓存离线")))

        async def final():
            rows = {row["name"]: row["result"] for row in await self.tool_rows(run)}
            self.assertIn("缓存暂不可用", rows["search_news"]["scope"])
            self.assertEqual(rows["read_news"]["content"], "Battery replacement announced.")
            return AgentAction(final={"summary": "结论：公告宣布更换电池。\n依据：订阅源刊登公告。\n待确认：覆盖范围。",
                "findings": [{"text": "公告宣布更换电池", "citations": [{"news_item_id": ids[0],
                    "quote": "Battery replacement announced."}]}], "limitations": ["仅核对订阅样本"],
                "visualizations": [{"component": "metric", "dataset_id": rows["analyze_evidence"]["dataset_id"],
                    "title": "引用公告数", "finding_indices": [0]}]})

        model = ResolvingModel(self.action("refresh_sources", source_ids=["feed"]),
            self.action("screen_news", decisions=[{"news_item_id": key, "status": status, "reason": reason}
                for key, status, reason in zip(ids, ("keep", "skip"), ("涉及电池", "体育新闻"))]),
            self.action("search_news", query="Battery"), self.action("read_news", news_item_id=ids[0]),
            self.action("analyze_evidence", news_item_ids=[ids[0]], group_by="total"), final)
        await execute_run(run, session_factory=self.sessions, ai_client=model, hooks=hooks)
        report = await analysis_result(self.sessions, run, owner_id=self.user_id)
        self.assertEqual(report.status, "success")
        self.assertEqual([s["news_item_id"] for s in report.sources], ids[:1])
        self.assertEqual(report.presentation["datasets"][0]["sample_size"], 1)
        async with self.sessions() as session:
            observed = (await session.execute(select(collection_observations.c.news_item_id).where(
                collection_observations.c.run_id == run))).scalars().all()
        self.assertEqual(observed, [UUID(ids[0])])
        self.assertEqual(len(self.requests), 1)

    async def test_rss_and_hotlist_refresh_do_not_require_or_send_search_query(self):
        item = NewsItem(channel="feed", source="feed", title="Battery notice", url="https://news.example/battery",
                        content="Battery replacement announced.")
        for keyword, expected in ((None, 3), ("Battery", 1)):
            with self.subTest(keyword=keyword):
                snapshot = self.snapshot()
                run = await submit_run(self.sessions, snapshot, owner_id=self.user_id)
                model = ScriptedModel(self.action("refresh_sources", source_ids=["feed", "hot"], keyword=keyword),
                                      self.final(item, self.user_id))
                await execute_run(run, session_factory=self.sessions, ai_client=model)
                self.assertEqual((await require_run(self.sessions, run, owner_id=self.user_id))["status"], "success")
                row = (await self.tool_rows(run))[0]
                self.assertIsNone(row["error_type"])
                self.assertEqual(row["result"]["statistics"], {"fetched_count": 3, "matched_count": expected, "returned_count": expected})
                self.assertEqual(row["result"]["operation"], "refresh")
                self.assertNotIn("query", row["arguments"])
                declarations = {tool["name"]: tool for tool in model.calls[0]["tools"]}
                self.assertIn("refresh_sources", declarations)
                self.assertNotIn("search_sources", declarations)
        for url in self.requests:
            self.assertNotIn("query", url.params)
            self.assertNotIn("keyword", url.params)
            self.assertEqual(dict(url.params), {"id": "hot"} if url.host == "hot.example" else {})

    async def test_native_search_keeps_platform_hits_without_literal_phrase_and_recovers(self):
        snapshot = self.snapshot()
        run = await submit_run(self.sessions, snapshot)
        item = NewsItem(channel="opencli", source="platform", title="电动汽车提价后的讨论",
                        url="https://forum.example/post", content="消费者关心购车补贴与售后服务。")
        model = ScriptedModel(self.action("search_sources", source_ids=["platform"], query="电动车 涨价"),
            self.action("read_news", news_item_id=str(item_identity(item))), self.final(item, None))
        original = AnalysisStore.tool_result
        async def interrupt(store, call, result, **kwargs):
            if call["name"] == "search_sources":
                raise asyncio.CancelledError()
            return await original(store, call, result, **kwargs)
        with patch.object(AnalysisStore, "tool_result", interrupt):
            with self.assertRaises(asyncio.CancelledError):
                await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertEqual(await resume_run(self.sessions, run), "queued")
        hooks = HookRegistry()
        @hooks.on("before_finish")
        async def lose_cache(event):
            await CandidateCache(event.context.analysis_session_id).clear()
        await execute_run(run, session_factory=self.sessions, ai_client=model, hooks=hooks)
        self.assertEqual((await require_run(self.sessions, run))["status"], "success")
        self.assertEqual(self.queries, ["电动车 涨价"])
        result = next(row["result"] for row in await self.tool_rows(run) if row["name"] == "search_sources")
        self.assertEqual(result["statistics"]["matched_count"], 1)
        self.assertEqual(result["items"][0]["source_id"], "platform")

    async def test_refresh_and_search_share_one_collection_budget(self):
        snapshot = self.snapshot(max_collection_calls=1)
        run = await submit_run(self.sessions, snapshot)
        item = NewsItem(channel="feed", source="feed", title="Battery notice", url="https://news.example/battery",
                        content="Battery replacement announced.")
        model = ScriptedModel(self.action("refresh_sources", source_ids=["feed"]),
            self.action("search_sources", source_ids=["platform"], query="电动车 涨价"), self.final(item, None))
        await execute_run(run, session_factory=self.sessions, ai_client=model)
        rows = await self.tool_rows(run)
        blocked = next(row for row in rows if row["name"] == "search_sources")
        self.assertEqual(blocked["error_type"], "ValueError")
        self.assertEqual(self.queries, [])
        self.assertEqual(len(self.requests), 1)

    async def test_refresh_distinguishes_filter_miss_empty_source_and_source_failure(self):
        # 模型得到来源状态和过滤前后统计，避免将关键词无命中误读为来源没有内容。
        async def collected(settings, **kwargs):
            from src.news.collect import CollectionFailure, CollectionResult, CollectionSourceResult
            item = NewsItem(channel="feed", source="feed", title="Sports", url="https://news.example/sport")
            return CollectionResult(items=[item], source_results=[CollectionSourceResult(source_id="feed", channel="feed",
                status="success", raw_count=1, valid_count=1, skipped_count=0, skip_reasons={}),
                CollectionSourceResult(source_id="hot", channel="newsnow", status="empty", raw_count=0,
                    valid_count=0, skipped_count=0, skip_reasons={})], failures=[CollectionFailure(
                    source_id="feed", channel="feed", stage="parse", error_type="InvalidItem", reason="fixture", attempts=1)])
        snapshot = self.snapshot()
        run = await submit_run(self.sessions, snapshot, owner_id=self.user_id)
        model = ScriptedModel(self.action("refresh_sources", source_ids=["feed", "hot"], keyword="Battery"),
            AgentAction(final={"summary": "未取得相关证据", "findings": [], "limitations": ["过滤无命中且来源有解析失败"]}))
        with patch("src.service.collection_service.collect_result", collected):
            await execute_run(run, session_factory=self.sessions, ai_client=model)
        result = (await self.tool_rows(run))[0]["result"]
        self.assertEqual(result["statistics"], {"fetched_count": 1, "matched_count": 0, "returned_count": 0})
        self.assertEqual([source["status"] for source in result["source_results"]], ["success", "empty"])
        self.assertEqual(result["failures"][0]["error_type"], "InvalidItem")
