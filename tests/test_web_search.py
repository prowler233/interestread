"""复用模型平台凭据的全网搜索；仅使用模拟 DeepSeek 响应和隔离数据库。"""
import asyncio
import json
import os
from cryptography.fernet import Fernet
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

import httpx
from pydantic import HttpUrl, SecretStr, ValidationError
from sqlalchemy import select, update

from config.agent_settings import AgentSettings, load_agent_snapshot
from config.crawl_settings import CrawlSettings, RAJSettings, RAJSource, PlatformSettings, PlatformSource, PlatformDetail
from src.agent.hooks import HookRegistry
from src.agent.models import AgentAction, ToolExecutionContext
from src.ai_client import AISettings, ServerAISettings
from src.db.analysis_store import AnalysisStore
from src.db.candidate_cache import CandidateBatch, CandidateCache
from src.db.database import now
from src.db.save_run_results import save_collected_news
from src.news.filter import FilterOutcome
from src.db.tables import analysis_sessions, analysis_tool_calls, news_items
from src.news.enrich import item_identity
from src.news.parse import NewsItem
from src.service.run_service import begin_run, require_run, resume_run, submit_run
from src.service.web_search_service import ProviderWebSearch
from src.service.content_service import ContentService, ContentFetchArgs
from src.tools.web_tools import WebSearchArgs, WebTools
from src.worker import execute_run
from test_accounts import AccountDatabaseFixture
from test_agent_loop import ScriptedModel



class WebSearchUnitTests(unittest.IsolatedAsyncioTestCase):
    def test_server_snapshot_never_infers_personal_search_from_global_key(self):
        for provider in ("deepseek", "zhipu"):
            settings = AgentSettings(_env_file=None, ai=ServerAISettings(provider=provider, models=["fixture"]))
            with patch("config.agent_settings.load_agent_settings", return_value=settings), \
                 patch.dict(os.environ, {"FILTER_AI__API_KEY": "fixture-web-key"}), \
                 patch.object(AgentSettings, "read_prompts", return_value=("fixture", {})), \
                 patch.object(CrawlSettings, "load", return_value=CrawlSettings(_env_file=None)):
                snapshot = load_agent_snapshot("调查事件")
            self.assertIsNone(snapshot["provider_search"])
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

    async def test_unowned_task_cannot_use_an_environment_key(self):
        store = SimpleNamespace(snapshot={"provider_search": {"provider": "deepseek"}}, limits={})
        with patch.dict(os.environ, {"FILTER_AI__API_KEY": "fixture-web-key"}), \
             patch("src.service.web_search_service.CandidateCache") as cache:
            with self.assertRaisesRegex(ValueError, "归属"):
                await ProviderWebSearch(store).search(WebSearchArgs(query="test"),
                    ToolExecutionContext(idempotency_key="key", tool_call_id=uuid4()))
            cache.assert_not_called()


class WebSearchPostgresTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.owner = UUID((await self.register())["id"])
        self.headers = {"Authorization": "Bearer " + await self.login()}
        self.enterContext(patch.dict(os.environ, {"USER_CREDENTIALS_ENCRYPTION_KEY": Fernet.generate_key().decode()}))
        saved = await self.client.put("/api/me/credentials/search/deepseek",
            headers=self.headers, json={"api_key": "fixture-web-key"})
        self.assertEqual(saved.status_code, 200, saved.text)
        self.requests = []
        self.status = 200
        self.item = NewsItem(channel="web", source="deepseek-web", title="Nova official recall",
            url="https://news.example/recall", source_excerpt="Search snippet", content="Nova recalled product X.")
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
            "provider_search": {"provider": "deepseek"}, "content_output_protocol": "content_only_v1", "question": "What happened?", "prompt": "fixture",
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
        self.item = self.item.model_copy(update={"content": "Partial body"})
        identity = str(item_identity(self.item, self.owner))
        snapshot = self.snapshot()
        snapshot["analysis"]["content_fetch"] = {"protocol": "content_v2", "public_provider": "deepseek"}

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
            AgentAction(tool_calls=[{"name": "fetch_news_content", "arguments": {"news_item_id": identity, "refresh": True}}]),
            AgentAction(tool_calls=[{"name": "read_news", "arguments": {"news_item_id": identity}}]),
            AgentAction(tool_calls=[{"name": "fetch_news_content", "arguments": {"news_item_id": identity, "refresh": True}}]),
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

    async def content_store(self, *, system=False, crawl=None, public=True):
        snapshot = self.snapshot()
        snapshot["analysis"]["content_fetch"] = {
            "protocol": "content_v2", "public_provider": "deepseek" if public else None}
        if crawl is not None:
            snapshot["analysis"]["collection"] = crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}})
        run = await submit_run(self.sessions, snapshot, owner_id=None if system else self.owner)
        version, _ = await begin_run(self.sessions, run, snapshot)
        store = AnalysisStore(self.sessions, run, version, snapshot["analysis"])
        await store.open()
        return store

    async def test_content_prefers_sql_then_session_candidates(self):
        store = await self.content_store(public=False)
        service = ContentService(store)
        cache = CandidateCache(store.session_id)
        self.addAsyncCleanup(cache.clear)
        full = self.item
        empty = full.model_copy(update={"content": "", "title": "No body",
                                        "url": HttpUrl("https://news.example/empty")})
        blank_title_variant = full.model_copy(update={"content": "  ", "title": "Other headline"})
        items = [full, empty, blank_title_variant]
        async with self.sessions.begin() as session:
            await save_collected_news(session, store.run_id, now(), items, items,
                [FilterOutcome(index=i, status="kept", reason="fixture") for i in range(len(items))])
            await session.execute(update(news_items).where(
                news_items.c.id == item_identity(blank_title_variant, self.owner)).values(last_seen_at=now()))
        await store.retain_candidate_evidence([empty], library_ids={str(item_identity(empty, self.owner))})
        await cache.put("with-body", CandidateBatch(output={}, items=[
            item.model_copy(update={"content": "Redis body"}) for item in items]))
        await cache.put("empty", CandidateBatch(output={}, items=[empty]))

        async def check(item, expected):
            key = item_identity(item, self.owner)
            for args in (ContentFetchArgs(news_item_id=key), ContentFetchArgs(url=item.url)):
                result = await service.fetch(args, ToolExecutionContext(
                    idempotency_key=str(uuid4()), tool_call_id=uuid4()))
                self.assertEqual(result["content"], expected)
                self.assertEqual(result["news_item_id"], str(key))
                self.assertEqual(result["retrieval_method"], "existing")

        with patch.object(CandidateCache, "items", side_effect=AssertionError("SQL 命中不读 Redis")):
            await check(full, full.content)
        await check(empty, "Redis body")
        await cache.clear()
        await check(empty, "Redis body")

    async def test_content_url_fallback_reuse_and_user_isolation(self):
        store = await self.content_store()
        item = self.item.model_copy(update={"channel": "opencli", "content": "Partial body"})
        await store.retain_candidate_evidence([item])
        requests = []
        def respond(request):
            requests.append(request)
            return httpx.Response(200, json={"title": "Page title", "content": "Complete page body"})
        service = ContentService(store, transport=httpx.MockTransport(respond))
        args = ContentFetchArgs(url=item.url)
        context = ToolExecutionContext(idempotency_key="reuse", tool_call_id=uuid4())
        reused = await service.fetch(args, context)
        self.assertEqual(reused["retrieval_method"], "existing")
        self.assertEqual(requests, [])
        args = args.model_copy(update={"refresh": True})
        context = ToolExecutionContext(idempotency_key="fetch-public", tool_call_id=uuid4())
        result = await service.fetch(args, context)
        self.assertEqual(result["retrieval_method"], "public_web")
        self.assertEqual(result["content"], "Complete page body")
        self.assertEqual(await service.fetch(args, context), result)
        self.assertEqual(len(requests), 1)
        # 外部 URL 可以读取；他人的资讯 ID 不得回退成无归属读取。
        other = await self.content_store(system=True)
        with self.assertRaises(LookupError):
            await ContentService(other).fetch(ContentFetchArgs(news_item_id=UUID(result["news_item_id"])),
                ToolExecutionContext(idempotency_key="foreign", tool_call_id=uuid4()))
        for url in ("http://127.0.0.1/page", "https://user:secret@news.example/page"):
            with self.assertRaises(ValueError):
                await service.fetch(ContentFetchArgs(url=url, refresh=True),
                    ToolExecutionContext(idempotency_key=url, tool_call_id=uuid4()))
        self.assertEqual(len(requests), 1)

    async def test_authorized_detail_preferred_and_revocation_falls_back_publicly(self):
        crawl = CrawlSettings(_env_file=None, platforms=PlatformSettings(sources=[
            PlatformSource(id="platform", name="平台搜索", site="fixture", command="search",
                args=["{query}"], fields={"title": "title", "url": "url"},
                detail=PlatformDetail(command="detail", args=["{url}"], url_hosts=["news.example"],
                    fields={"content": "body", "author": "author", "version_summary": "details"}))]))
        store = await self.content_store(system=True, crawl=crawl, public=False)
        self.assertIn("fetch_news_content", WebTools(store).tools)
        item = self.item.model_copy(update={"content": "Partial body"})
        await store.retain_candidate_evidence([item])
        args = ContentFetchArgs(url=item.url, refresh=True)
        runner = AsyncMock(return_value=json.dumps({"ok": True, "data": {
            "body": "Platform full body", "author": "Platform author", "details": "Related details"}}).encode())
        context = ToolExecutionContext(idempotency_key="platform-detail", tool_call_id=uuid4())
        with patch("src.service.content_service.CrawlSettings.load", return_value=crawl), \
             patch("src.news.collect._opencli", runner), \
             patch("src.service.content_service.request_provider") as public:
            result = await ContentService(store).fetch(args, context)
            self.assertEqual(result["retrieval_method"], "opencli_detail")
            self.assertEqual(result["author"], "Platform author")
            self.assertEqual(result["version_summary"], "Related details")
            self.assertEqual(runner.call_args.args[1].command, "detail")
            self.assertEqual(runner.call_args.args[1].args, [str(item.url)])
            public.assert_not_called()
        # 普通用户没有服务器登录态授权，即使 URL 和原始渠道匹配也只能读取公开网页。
        personal = await self.content_store(crawl=crawl)
        requests = []
        def respond(request):
            requests.append(request)
            return httpx.Response(200, json={"content": "Public body"})
        with patch("src.news.collect._opencli", runner):
            result = await ContentService(personal, transport=httpx.MockTransport(respond)).fetch(
                args, ToolExecutionContext(idempotency_key="personal", tool_call_id=uuid4()))
        self.assertEqual(result["retrieval_method"], "public_web")
        self.assertEqual(runner.await_count, 1)
        # 系统权限撤回后不执行旧命令，也不能借用个人或环境 Key 回退公开读取。
        system = await self.content_store(system=True, crawl=crawl)
        revoked = crawl.model_copy(update={"platforms": crawl.platforms.model_copy(update={"enabled": False})})
        with patch("src.service.content_service.CrawlSettings.load", return_value=revoked), \
             patch("src.news.collect._opencli", runner), self.assertRaisesRegex(ValueError, "独立搜索"):
            await ContentService(system, transport=httpx.MockTransport(respond)).fetch(
                args, ToolExecutionContext(idempotency_key="revoked", tool_call_id=uuid4()))
        self.assertEqual(runner.await_count, 1)

    async def test_rss_link_uses_authorized_opencli_web_reader(self):
        crawl = CrawlSettings(_env_file=None, platforms=PlatformSettings(web_read_hosts=["news.example"]))
        store = await self.content_store(system=True, crawl=crawl, public=False)
        self.assertIn("fetch_news_content", WebTools(store).tools)
        item = self.item.model_copy(update={"channel": "feed", "source": "rss-example", "content": ""})
        await store.retain_candidate_evidence([item])
        args = ContentFetchArgs(news_item_id=item_identity(item))
        context = ToolExecutionContext(idempotency_key="opencli-rss", tool_call_id=uuid4())
        runner = AsyncMock(return_value=b"# Article title\n\n---\n\nActual article text.\n")
        with patch("src.service.content_service.CrawlSettings.load", return_value=crawl), \
             patch("src.news.collect._run_opencli", runner), \
             patch("src.service.content_service.request_provider") as public:
            service = ContentService(store)
            result = await service.fetch(args, context)
            self.assertEqual(result["content"], "Actual article text.")
            self.assertEqual(result["retrieval_method"], "opencli_web")
            self.assertEqual(result["news_item_id"], str(item_identity(item)))
            self.assertEqual(runner.call_args.args[1:5], ("web", "read", "--url", str(item.url)))
            self.assertIn("--stdout", runner.call_args.args)
            self.assertEqual(await service.fetch(args, context), result)
            public.assert_not_called()
        self.assertEqual(runner.await_count, 1)

        personal = await self.content_store(crawl=crawl, public=False)
        self.assertNotIn("fetch_news_content", WebTools(personal).tools)
        revoked = crawl.model_copy(update={"platforms": PlatformSettings()})
        revoked_context = ToolExecutionContext(idempotency_key="web-revoked", tool_call_id=uuid4())
        with patch("src.service.content_service.CrawlSettings.load", return_value=revoked), \
             patch("src.news.collect._run_opencli", runner), self.assertRaisesRegex(ValueError, "无已授权"):
            await ContentService(store).fetch(args.model_copy(update={"refresh": True}), revoked_context)
        self.assertEqual(runner.await_count, 1)

        public_store = await self.content_store(system=True, crawl=crawl)
        with patch("src.service.content_service.CrawlSettings.load", return_value=crawl), \
             patch("src.news.collect._run_opencli", side_effect=FileNotFoundError), \
             patch("src.service.content_service.request_provider", return_value={"content": "Public fallback"}) as public:
            result = await ContentService(public_store).fetch(ContentFetchArgs(url=item.url),
                ToolExecutionContext(idempotency_key="unavailable-opencli", tool_call_id=uuid4()))
            self.assertEqual((result["retrieval_method"], result["content"]), ("public_web", "Public fallback"))
            public.assert_awaited_once()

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
