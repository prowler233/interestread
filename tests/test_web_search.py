"""复用模型平台凭据的全网搜索；仅使用模拟 DeepSeek 响应和隔离数据库。"""
import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
from pydantic import SecretStr, ValidationError
from sqlalchemy import select

from config.agent_settings import AgentSettings, load_agent_snapshot
from config.crawl_settings import CrawlSettings, RAJSettings, RAJSource
from src.agent.hooks import HookRegistry
from src.agent.models import AgentAction, ToolExecutionContext
from src.ai_client import AIConnectionSettings, AISettings
from src.db.analysis_store import AnalysisStore
from src.db.candidate_cache import CandidateCache
from src.db.tables import analysis_sessions, analysis_tool_calls
from src.news.enrich import item_identity
from src.news.parse import NewsItem
from src.service.run_service import require_run, resume_run, submit_run
from src.service.web_search_service import ProviderWebSearch
from src.service.content_service import ContentService
from src.tools.web_tools import WebSearchArgs, WebTools
from src.worker import execute_run
from test_accounts import AccountDatabaseFixture
from test_agent_loop import ScriptedModel


def connection(url="https://api.deepseek.com/v1/chat/completions"):
    return AIConnectionSettings(_env_file=None, url=url, api_key=SecretStr("fixture-web-key"))


class WebSearchUnitTests(unittest.IsolatedAsyncioTestCase):
    def test_official_deepseek_key_automatically_enables_only_supported_provider(self):
        for provider, url, expected in (("deepseek", "https://api.deepseek.com/chat/completions", True),
            ("deepseek", "https://proxy.example/chat/completions", False),
            ("zhipu", "https://api.deepseek.com/chat/completions", False)):
            settings = AgentSettings(_env_file=None, ai=AISettings(provider=provider, models=["fixture"]))
            with patch("config.agent_settings.load_agent_settings", return_value=settings), \
                 patch("config.agent_settings.load_ai_connection", return_value=connection(url)), \
                 patch.object(AgentSettings, "read_prompts", return_value=("fixture", {})), \
                 patch.object(CrawlSettings, "load", return_value=CrawlSettings(_env_file=None)):
                snapshot = load_agent_snapshot("调查事件")
            self.assertEqual(bool(snapshot["provider_search"]), expected)
            self.assertNotIn("fixture-web-key", json.dumps(snapshot))

    def test_tool_validates_query_and_never_accepts_credentials_or_endpoint(self):
        store = SimpleNamespace(snapshot={"provider_search": {"provider": "deepseek"}}, limits={})
        tools = WebTools(store)
        self.assertIn("web_search", tools.tools)
        self.assertEqual(tools.validate("web_search", {"query": "  test  "}).query, "test")
        for args in ({"query": " "}, {"query": "x" * 129}, {"query": "test", "url": "https://evil.example"},
                     {"query": "test", "api_key": "secret"}):
            with self.subTest(args=args), self.assertRaises(ValidationError):
                tools.validate("web_search", args)
        for limits in ({"max_collection_calls": 0}, {"cost_budget_usd": 1}):
            store.limits = limits
            self.assertNotIn("web_search", WebTools(store).tools)
        self.assertNotIn("web_search", WebTools(SimpleNamespace(snapshot={}, limits={})).tools)

    async def test_connection_change_cannot_send_existing_key_to_another_host(self):
        store = SimpleNamespace(snapshot={"provider_search": {"provider": "deepseek"}}, limits={})
        for url in ("https://proxy.example/chat/completions", "http://api.deepseek.com/chat/completions"):
            with patch("src.service.web_search_service.load_ai_connection", return_value=connection(url)), \
                 patch("src.service.web_search_service.CandidateCache") as cache:
                with self.assertRaisesRegex(ValueError, "官方接口"):
                    await ProviderWebSearch(store).search(WebSearchArgs(query="test"),
                        ToolExecutionContext(idempotency_key="key", tool_call_id=uuid4()))
                cache.assert_not_called()


class WebSearchPostgresTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.owner = UUID((await self.register())["id"])
        self.headers = {"Authorization": "Bearer " + await self.login()}
        self.requests = []
        self.status = 200
        self.item = NewsItem(channel="web", source="deepseek-web", title="Nova official recall",
            url="https://news.example/recall", source_excerpt="Search snippet", content="Nova recalled product X.")
        self.enterContext(patch("src.service.web_search_service.load_ai_connection", return_value=connection()))
        self.enterContext(patch("src.tools.web_tools.ProviderWebSearch", side_effect=lambda store:
            ProviderWebSearch(store, transport=httpx.MockTransport(self.respond))))

    def respond(self, request):
        self.requests.append(request)
        self.assertEqual(str(request.url), "https://api.deepseek.com/v1/tools/search")
        self.assertEqual(request.headers["Authorization"], "Bearer fixture-web-key")
        if self.status != 200:
            return httpx.Response(self.status, json={"error": {"message": "fixture-web-key"}})
        return httpx.Response(200, json={"results": [{"title": self.item.title, "url": str(self.item.url),
            "snippet": self.item.source_excerpt, "content": self.item.content, "date": None,
            "summary": "Unverified generated summary"}]})

    def snapshot(self, **limits):
        return {"execution": {"task_type": "agent", "resolved_mode": "agent"}, "analysis": {
            "provider_search": {"provider": "deepseek"}, "question": "What happened?", "prompt": "fixture",
            "collection": CrawlSettings(_env_file=None).model_dump(mode="json", exclude={"newsnow": {"headers"}}),
            "ai": AISettings(provider="deepseek", models=["fixture"], max_tokens=512).model_dump(
                mode="json", exclude={"url", "api_key"}),
            "limits": AgentSettings(_env_file=None, runtime={"retry_initial_seconds": 0, "retry_max_seconds": 0,
                "input_price_per_million": 1, "output_price_per_million": 1, **limits}).effective_limits()}}

    def model(self):
        identity = str(item_identity(self.item, self.owner))
        return ScriptedModel(AgentAction(tool_calls=[{"name": "web_search", "arguments": {"query": "Nova recall"}}]),
            AgentAction(tool_calls=[{"name": "read_news", "arguments": {"news_item_id": identity}}]),
            AgentAction(final={"summary": "Recall", "findings": [{"text": "Recall", "citations": [{
                "news_item_id": identity, "quote": self.item.content}]}], "limitations": []}))


    async def test_search_then_fetch_and_read_body_before_final_citation(self):
        """先用摘要选候选，再补正文；后续读取不能被旧搜索缓存覆盖。"""
        body = self.item.content
        self.item = self.item.model_copy(update={"content": ""})
        identity = str(item_identity(self.item, self.owner))
        snapshot = self.snapshot()
        snapshot["analysis"]["content_fetch"] = {"provider": "deepseek"}

        def respond(request):
            if request.url.path.endswith("/search"):
                self.assertFalse(json.loads(request.content)["need_content"])
                return self.respond(request)
            self.requests.append(request)
            self.assertEqual(str(request.url), "https://api.deepseek.com/v1/tools/fetch")
            self.assertEqual(json.loads(request.content), {"url": str(self.item.url)})
            return httpx.Response(200, json={"title": "Different page title", "content": body})

        model = ScriptedModel(
            AgentAction(tool_calls=[{"name": "web_search", "arguments": {"query": "Nova recall"}}]),
            AgentAction(tool_calls=[{"name": "read_news", "arguments": {"news_item_id": identity}}]),
            AgentAction(tool_calls=[{"name": "fetch_news_content", "arguments": {"news_item_id": identity}}]),
            AgentAction(tool_calls=[{"name": "read_news", "arguments": {"news_item_id": identity}}]),
            AgentAction(tool_calls=[{"name": "fetch_news_content", "arguments": {"news_item_id": identity}}]),
            AgentAction(final={"summary": "Recall", "findings": [{"text": "Recall", "citations": [{
                "news_item_id": identity, "quote": body}]}], "limitations": []}))
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        transport = httpx.MockTransport(respond)
        with patch("src.tools.web_tools.ProviderWebSearch", side_effect=lambda store:
                ProviderWebSearch(store, transport=transport)), \
             patch("src.tools.web_tools.ContentService", side_effect=lambda store:
                ContentService(store, transport=transport)):
            await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run, owner_id=self.owner))["status"], "success")
        self.assertEqual(len(self.requests), 2)
        saved = (await self.client.get(f"/api/news/{identity}", headers=self.headers)).json()
        self.assertEqual(saved["content"], body)
        self.assertEqual(saved["title"], self.item.title)
        async with self.sessions() as session:
            calls = (await session.execute(select(analysis_tool_calls).join(analysis_sessions).where(
                analysis_sessions.c.run_id == run))).mappings().all()
        reads = [call for call in calls if call["name"] == "read_news"]
        self.assertEqual(len(reads), 2)
        self.assertTrue(any(body in json.dumps(dict(call), default=str) for call in reads))

    async def test_search_evidence_survives_interruption_and_stays_private(self):
        snapshot = self.snapshot()
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        model = self.model()
        original = AnalysisStore.tool_result
        async def interrupt(store, call, result, **kwargs):
            if call["name"] == "web_search":
                raise asyncio.CancelledError()
            return await original(store, call, result, **kwargs)
        with patch.object(AnalysisStore, "tool_result", interrupt):
            with self.assertRaises(asyncio.CancelledError):
                await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertEqual(await resume_run(self.sessions, run, owner_id=self.owner), "queued")
        hooks = HookRegistry()
        @hooks.on("before_finish")
        async def lose_cache(event):
            await CandidateCache(event.context.analysis_session_id).clear()
        await execute_run(run, session_factory=self.sessions, ai_client=model, hooks=hooks)
        row = await require_run(self.sessions, run, owner_id=self.owner)
        self.assertEqual(row["status"], "success")
        self.assertEqual(len(self.requests), 1)
        self.assertEqual(json.loads(self.requests[0].content), {"query": "Nova recall", "count": 5, "need_content": True})
        payload = (await self.client.get(f"/api/runs/{run}/result", headers=self.headers)).json()
        self.assertTrue(payload["usage"]["external_cost_unknown"])
        self.assertIsNone(payload["usage"]["cost_usd"])
        identity = item_identity(self.item, self.owner)
        self.assertEqual((await self.client.get(f"/api/news/{identity}", headers=self.headers)).json()["channel"], "web")
        self.assertEqual((await self.client.get(f"/api/news/{identity}", headers={"Authorization": "Bearer shared-business-key"})).status_code, 404)
        async with self.sessions() as session:
            calls = (await session.execute(select(analysis_tool_calls).join(analysis_sessions).where(
                analysis_sessions.c.run_id == run))).mappings().all()
        self.assertNotIn("fixture-web-key", json.dumps([dict(call) for call in calls], default=str))
        self.assertNotIn("Unverified generated summary", json.dumps(model.calls, default=str))

    async def test_temporary_failure_retries_and_permanent_failure_does_not(self):
        for status, attempts in ((429, 2), (401, 1)):
            self.status = status
            self.requests.clear()
            snapshot = self.snapshot()
            run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
            model = ScriptedModel(AgentAction(tool_calls=[{"name": "web_search", "arguments": {"query": "Nova"}}]),
                AgentAction(final={"summary": "No evidence", "findings": [], "limitations": ["Search unavailable"]}))
            await execute_run(run, session_factory=self.sessions, ai_client=model)
            self.assertEqual(len(self.requests), attempts)
            self.assertNotIn("fixture-web-key", json.dumps(model.calls, default=str))

    async def test_zero_shared_budget_never_calls_provider(self):
        snapshot = self.snapshot(max_collection_calls=0)
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        model = ScriptedModel(AgentAction(final={"summary": "No evidence", "findings": [], "limitations": ["Search disabled"]}))
        await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertNotIn("web_search", {tool["name"] for tool in model.calls[0]["tools"]})
        self.assertEqual(self.requests, [])

    async def test_provider_search_shares_quota_with_source_refresh(self):
        from src.news.collect import CollectionResult
        crawl = CrawlSettings(_env_file=None, RAJ=RAJSettings(feeds=[RAJSource(
            id="feed", name="Feed", url="https://feed.example/rss")]))
        snapshot = self.snapshot(max_collection_calls=1)
        snapshot["analysis"]["collection_tool_protocol"] = "search_refresh_v2"
        snapshot["analysis"]["collection"] = crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}})
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        model = ScriptedModel(AgentAction(tool_calls=[{"name": "refresh_sources", "arguments": {"source_ids": ["feed"]}}]),
            AgentAction(tool_calls=[{"name": "web_search", "arguments": {"query": "Nova"}}]),
            AgentAction(final={"summary": "No evidence", "findings": [], "limitations": ["Shared budget exhausted"]}))
        async def empty(settings, **kwargs):
            return CollectionResult()
        with patch("src.service.collection_service.CrawlSettings.load", return_value=crawl), \
             patch("src.service.collection_service.collect_result", empty):
            await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertEqual(self.requests, [])
        async with self.sessions() as session:
            blocked = (await session.execute(select(analysis_tool_calls).join(analysis_sessions).where(
                analysis_sessions.c.run_id == run, analysis_tool_calls.c.name == "web_search"))).mappings().one()
        self.assertEqual(blocked["error_type"], "ValueError")
