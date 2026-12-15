"""两用户与系统范围的端到端隔离、配置覆盖及后台恢复测试。"""
import asyncio
import os
import tempfile
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
from alembic import command
from alembic.config import Config
from sqlalchemy import func, select, text, update

from config.crawl_settings import CrawlSettings, NewsNowSettings, PlatformSettings, PlatformSource, RAJSettings, RAJSource
from config.agent_settings import AgentSettings
from src.agent.models import AgentAction
from src.agent.hooks import HookRegistry
from src.ai_client import AISettings
from src.db.analysis_store import AnalysisStore
from src.db.database import ExecutionLost, now
from src.db.save_run_results import save_collected_news
from src.db.tables import processing_runs, task_outbox
from src.event_client import EventClient
from src.schemas import TrackInvestigation
from src.news.enrich import item_identity
from src.news.filter import FilterOutcome, load_filter_settings
from src.news.parse import NewsItem
from src.service.analysis_service import analysis_result, build_analysis_tools, execute_analysis
from src.service.collection_service import SupplementaryCollection
from src.service.event_service import EventNotFound
from src.service.news_service import NewsNotFound
from src.service.run_service import begin_run, get_run_execution, require_run, submit_run
from src.tools.event_tools import EventReadArgs, EventSearchArgs, EventTools
from src.tools.news_tools import HistoryArgs, NewsArgs, NewsTools, ReadArgs, SearchArgs, SourcesArgs
from src.worker import execute_run
from test_accounts import AccountDatabaseFixture
from test_agent_loop import ScriptedModel


class MultiUserTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.alice = await self.register("alice")
        self.bob = await self.register("bob")
        self.aid, self.bid = UUID(self.alice["id"]), UUID(self.bob["id"])
        self.ah, self.bh = self.headers(await self.login("alice")), self.headers(await self.login("bob"))
        self.sh = self.headers("shared-business-key")
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.filter_path = Path(self.directory.name) / "filter.yaml"
        self.filter_path.write_text('search_max_terms: 4\nsearch_max_chars: 200\n', encoding="utf-8")
        self.crawl = CrawlSettings(newsnow=NewsNowSettings(enabled=False), interval=0,
            platforms=PlatformSettings(enabled=True, sources=[PlatformSource(id="private", name="private",
                site="reddit", command="search", args=["{query}"], fields={"title": "title", "url": "url"})]),
            RAJ=RAJSettings(feeds=[RAJSource(id="wire", name="Wire", url="https://wire.example/feed"),
                                  RAJSource(id="other", name="Other", url="https://other.example/feed")]))
        self.enterContext(patch("src.service.extraction_service.CrawlSettings.load", return_value=self.crawl))
        for headers in (self.ah, self.bh):
            await self.client.put("/api/me/preferences", headers=headers,
                json={"default_task_type": "workflow", "source_ids": ["wire", "other"], "keyword": {"include": [], "exclude": []}})
        self.enterContext(patch("src.service.extraction_service.load_filter_settings",
                                side_effect=lambda **kw: load_filter_settings(self.filter_path, **kw)))

    async def new_run(self, headers=None, **body):
        if headers == self.sh:
            body.setdefault("task_type", "workflow")
        response = await self.client.post("/api/runs", json=body, headers=headers or self.ah)
        self.assertEqual(response.status_code, 202, response.text)
        return UUID(response.json()["run_id"])

    async def seed(self, owner_id, content="Nova battery recall evidence", source="wire"):
        run_id = await submit_run(self.sessions, {"fixture": "seed"}, owner_id=owner_id)
        version, _ = await begin_run(self.sessions, run_id, {})
        item = NewsItem(channel="feed", source=source, title="Nova battery recall",
                        url="https://arxiv.org/abs/2601.12345", content=content, observed_at=now())
        async with self.sessions.begin() as session:
            await save_collected_news(session, run_id, now(), [item], [item],
                                      [FilterOutcome(index=0, status="kept", reason="fixture")])
        return item_identity(item, owner_id), run_id, version, item

    async def test_run_idempotency_ownership_and_cross_scope_mutation_denial(self):
        run = await self.new_run()
        repeated = await self.new_run(run_id=str(run), task_type="agent", question="changed")
        self.assertEqual(run, repeated)
        for headers in (self.bh, self.sh):
            for path in (f"/api/runs/{run}", f"/api/runs/{run}/errors", f"/api/runs/{run}/result",
                         f"/api/runs/{run}/analysis/trace"):
                self.assertEqual((await self.client.get(path, headers=headers)).status_code, 404, path)
            for suffix in ("cancel", "resume"):
                self.assertEqual((await self.client.post(f"/api/runs/{run}/{suffix}", headers=headers)).status_code, 404)
            collision = await self.client.post("/api/runs", json={"run_id": str(run), "task_type": "workflow"}, headers=headers)
            self.assertEqual(collision.status_code, 404)
            self.assertEqual((await self.client.get("/api/runs", headers=headers)).json()["total"], 0)
        self.assertEqual((await require_run(self.sessions, run, owner_id=self.aid))["status"], "queued")
        async with self.sessions() as session:
            self.assertEqual((await session.execute(select(func.count()).select_from(task_outbox))).scalar_one(), 1)
        self.assertEqual((await self.client.post(f"/api/runs/{run}/cancel", headers=self.ah)).status_code, 200)
        self.assertEqual((await self.client.post(f"/api/runs/{run}/resume", headers=self.ah)).status_code, 409)
        # 并发使用同一幂等 ID，不能创建出不同用户共用的任务。
        fresh = str(uuid4())
        responses = await asyncio.gather(*(self.client.post("/api/runs", json={"run_id": fresh}, headers=h)
                                          for h in (self.ah, self.bh)))
        self.assertEqual(sorted(r.status_code for r in responses), [202, 404])

    async def test_worker_collection_news_identity_and_public_mode_isolation(self):
        async def feed(request):
            return httpx.Response(200, text='<rss version="2.0"><channel><title>Wire</title><item>'
                '<title>Nova battery recall</title><link>https://news.example/recall</link>'
                '<description>Nova battery recall evidence</description></item></channel></rss>')
        runs = [await self.new_run(headers=h, source_ids=["wire"]) for h in (self.ah, self.bh, self.sh)]
        for run in runs:
            await execute_run(run, session_factory=self.sessions, transport=httpx.MockTransport(feed))
        ids = []
        for run, headers in zip(runs, (self.ah, self.bh, self.sh)):
            result = await self.client.get(f"/api/runs/{run}/result", headers=headers)
            self.assertEqual(result.status_code, 200, result.text)
            self.assertEqual(result.json()["status"], "success")
            page = (await self.client.get("/api/news", headers=headers)).json()
            self.assertEqual(page["total"], 1)
            item_id = page["items"][0]["id"]
            ids.append(item_id)
            self.assertEqual(result.json()["outcomes"][0]["identity"], item_id)
            history = (await self.client.get(f"/api/news/{item_id}/observations", headers=headers)).json()
            self.assertEqual(history["total"], 1)
            self.assertEqual(history["items"][0]["run_id"], str(run))
        self.assertEqual(len(set(ids)), 3)
        for path in (f"/api/news/{ids[0]}", f"/api/news/{ids[0]}/observations"):
            self.assertEqual((await self.client.get(path, headers=self.bh)).status_code, 404)
        # 关闭共享认证仅公开系统范围，个人数据仍须用户会话。
        self.settings.auth_enabled = False
        public = (await self.client.get("/api/news")).json()
        self.assertEqual([item["id"] for item in public["items"]], [ids[2]])
        self.assertEqual((await self.client.get(f"/api/news/{ids[0]}")).status_code, 404)
        self.assertEqual((await self.client.get("/api/news", headers=self.headers("invalid"))).status_code, 401)

    async def test_preferences_precedence_snapshot_resume_and_source_boundaries(self):
        body = {"default_task_type": "workflow", "source_ids": ["other"],
                "keyword": {"include": ["personal"], "exclude": []}}
        await self.client.put("/api/me/preferences", json=body, headers=self.ah)
        with patch.dict(os.environ, {"FILTER_KEYWORD__INCLUDE": '["environment"]'}):
            run = await self.new_run()
            snapshot = (await get_run_execution(self.sessions, run))["config_snapshot"]
            self.assertEqual(snapshot["filter"]["keyword"]["include"], ["personal"])
            self.assertEqual([s["id"] for s in snapshot["crawl"]["RAJ"]["feeds"] if s["enabled"]], ["other"])
            explicit = await self.new_run(source_ids=["wire"], keyword={"include": [], "exclude": []})
            override = (await get_run_execution(self.sessions, explicit))["config_snapshot"]
            self.assertEqual(override["filter"]["keyword"]["include"], [])
            bob_run = await self.new_run(headers=self.bh)
            self.assertEqual((await get_run_execution(self.sessions, bob_run))["config_snapshot"]["filter"]["keyword"]["include"], [])
        # 偏好变更、环境变更及恢复不重写已创建任务快照，旧执行者不能提交。
        version, _ = await begin_run(self.sessions, run, {})
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == run).values(
                lease_expires_at=now() - timedelta(seconds=1)))
        await self.client.put("/api/me/preferences", json={}, headers=self.ah)
        self.assertEqual((await self.client.post(f"/api/runs/{run}/resume", headers=self.ah)).status_code, 202)
        self.assertEqual((await get_run_execution(self.sessions, run))["config_snapshot"], snapshot)
        store = AnalysisStore(self.sessions, run, version, {"limits": {}})
        with self.assertRaises(ExecutionLost):
            async with store.transaction():
                pass
        private = await self.client.post("/api/runs", json={"source_ids": ["private"]}, headers=self.ah)
        self.assertEqual(private.status_code, 422)
        self.assertFalse(snapshot["crawl"]["platforms"]["enabled"])
        # Workflow 的个人选择不缩小 Agent 的调查目录，也不能授权服务器私有平台。
        await self.client.put("/api/me/preferences", json={**body, "default_task_type": "agent"}, headers=self.ah)
        analysis = {"question": "Nova?", "collection": self.crawl.model_dump(mode="json")}
        with patch("config.agent_settings.load_agent_snapshot", return_value=analysis):
            agent = await self.new_run(question="Nova?")
        agent_snapshot = (await get_run_execution(self.sessions, agent))["config_snapshot"]
        self.assertEqual(agent_snapshot["execution"]["resolved_mode"], "agent")
        self.assertEqual(len([s for s in agent_snapshot["analysis"]["collection"]["RAJ"]["feeds"] if s["enabled"]]), 2)
        self.assertFalse(agent_snapshot["analysis"]["collection"]["platforms"]["enabled"])
        self.assertEqual((await self.client.post("/api/runs", json={}, headers=self.ah)).status_code, 422)

    async def investigation(self,owner,news_id):
        from test_agent_loop import AgentPostgresTests
        snapshot = AgentPostgresTests().snapshot()
        run = await submit_run(self.sessions,snapshot,owner_id=owner)
        model = ScriptedModel(AgentAction(tool_calls=[{"name":"read_news","arguments":{"news_item_id":str(news_id)}}]),
            AgentAction(final={"summary":"Nova","findings":[{"text":"Recall",
                "citations":[{"news_item_id":news_id,"quote":"Nova battery recall"}]}]}))
        await execute_analysis(self.sessions,run,snapshot,client=model)
        self.assertEqual((await require_run(self.sessions,run,owner_id=owner))["status"],"success")
        return run

    async def test_event_client_retries_after_commit_once_per_action(self):
        self.settings.active_runs = 4
        news_id, *_ = await self.seed(self.aid)
        origin = await self.investigation(self.aid,news_id)
        submitted = []

        async def deliver(request):
            response = await self.client.post(request.url.path,content=request.content,
                headers={**self.ah,"Content-Type":"application/json"})
            self.assertIn(response.status_code,(201,202),response.text)
            submitted.append(response.json().get("run_id") or response.json()["event_id"])
            if len(submitted)==1:
                raise httpx.ReadTimeout("提交成功后响应丢失",request=request)
            if len(submitted)==3:
                return httpx.Response(504)
            return httpx.Response(response.status_code,json=response.json())

        with patch("config.agent_settings.load_agent_snapshot",side_effect=lambda q:{"question":q}):
            async with httpx.AsyncClient(base_url="http://test",transport=httpx.MockTransport(deliver)) as http:
                client = EventClient(http)
                created = await client.create(TrackInvestigation(investigation_id=origin))
                event_id = UUID(created["event_id"])
                refreshed = await client.refresh(event_id)
                await client.refresh(event_id,run_id=UUID(refreshed["run_id"]))
        self.assertEqual(submitted,[str(event_id)]*2+[refreshed["run_id"]]*3)
        row = await require_run(self.sessions,UUID(refreshed["run_id"]),owner_id=self.aid)
        self.assertEqual(row["config_snapshot"]["tracking"]["previous"],str(origin))
        self.assertIn(str(news_id),row["config_snapshot"]["analysis"]["question"])
        async with self.sessions() as session:
            self.assertEqual(await session.scalar(select(func.count()).select_from(task_outbox).where(
                task_outbox.c.run_id==row["id"])),1)

    async def test_user_limits_are_atomic_and_idempotent(self):
        self.settings.active_runs = self.settings.daily_runs = 1
        replies = await asyncio.gather(*(self.client.post("/api/runs", headers=self.ah,
            json={"run_id": str(uuid4())}) for _ in range(4)))
        self.assertEqual(sorted(r.status_code for r in replies), [202, 429, 429, 429])
        run_id = next(r.json()["run_id"] for r in replies if r.status_code == 202)
        self.assertEqual(str(await self.new_run(run_id=run_id)), run_id)
        self.assertEqual((await self.client.get("/api/me/usage", headers=self.ah)).json()["today"], 1)
        async with self.sessions() as session:
            self.assertEqual(await session.scalar(select(func.count()).select_from(task_outbox)), 1)
        await self.new_run(self.bh)
        self.settings.daily_runs = 2
        blocked = await self.client.post("/api/runs", headers=self.ah, json={})
        self.assertEqual(blocked.status_code, 429)
        self.assertEqual(blocked.headers["Retry-After"], "5")

    async def test_news_and_event_tools_cannot_read_other_users_or_system_evidence(self):
        aid, _, _, _ = await self.seed(self.aid)
        bid, _, _, _ = await self.seed(self.bid, content="Bob private evidence", source="bob-only")
        sid, _, _, _ = await self.seed(None, source="system-only")
        tools = NewsTools(self.sessions, owner_id=self.aid)
        found = await tools.search(SearchArgs(query="Nova"))
        self.assertEqual([str(row["news_item_id"]) for row in found["items"]], [str(aid)])
        sources = await tools.sources(SourcesArgs())
        self.assertEqual([row["source_id"] for row in sources["items"]], ["wire"])
        for news_id in (bid, sid):
            for method, args in ((tools.read, ReadArgs(news_item_id=news_id)),
                                 (tools.history, HistoryArgs(news_item_id=news_id)),
                                 (tools.paper, NewsArgs(news_item_id=news_id))):
                with self.assertRaises(NewsNotFound):
                    await method(args)
        event_ids = []
        for owner,news_id,headers in ((self.aid,aid,self.ah),(self.bid,bid,self.bh)):
            run=await self.investigation(owner,news_id)
            response=await self.client.post("/api/events",json={"investigation_id":str(run)},headers=headers)
            self.assertEqual(response.status_code,201,response.text)
            event_ids.append(response.json()["event_id"])
        event_tools = EventTools(self.sessions, owner_id=self.aid)
        found = await event_tools.search(EventSearchArgs(query="Nova"))
        self.assertEqual([str(row["event_id"]) for row in found["items"]], [event_ids[0]])
        with self.assertRaises(EventNotFound):
            await event_tools.read(EventReadArgs(event_id=event_ids[1]))
        own = (await self.client.get(f"/api/events/{event_ids[0]}", headers=self.ah)).json()
        self.assertEqual({row["evidence"]["news_item_id"] for row in own["news"]}, {str(aid)})
        for path in (f"/api/events/{event_ids[1]}",):
            self.assertEqual((await self.client.get(path, headers=self.ah)).status_code, 404)
        self.assertEqual((await self.client.post(f"/api/events/{event_ids[1]}/refresh", json={}, headers=self.ah)).status_code, 404)
        self.assertEqual((await self.client.post("/api/events",json={"investigation_id":str(run)},headers=self.ah)).status_code,404)

    async def test_agent_owner_loaded_from_database_and_final_candidate_commit_is_scoped(self):
        # 模型及来源调用使用模拟响应，实际执行原有 Agent 循环和事务。
        aid, _, _, _ = await self.seed(self.aid)
        await self.seed(self.bid, content="private Bob evidence", source="bob-only")
        snapshot = {"execution": {"task_type": "agent", "resolved_mode": "agent"}, "analysis": {
            "question": "Nova?", "prompt": "fixture", "ai": AISettings(provider="zhipu", models=["fixture"],
                max_tokens=512).model_dump(mode="json", exclude={"url", "api_key"}),
            "limits": AgentSettings(_env_file=None).effective_limits(),
            "collection": self.crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}})}}
        run = await submit_run(self.sessions, snapshot, owner_id=self.aid)
        final = AgentAction(final={"summary": "Evidence", "findings": [{"text": "Recall",
            "citations": [{"news_item_id": aid, "quote": "Nova battery recall evidence"}]}], "limitations": []})
        model = ScriptedModel(AgentAction(tool_calls=[{"name": "read_news", "arguments": {"news_item_id": str(aid)}}]), final)
        await execute_analysis(self.sessions, run, snapshot, client=model)
        self.assertEqual((await analysis_result(self.sessions, run, owner_id=self.aid)).status, "success")
        self.assertEqual((await self.client.get(f"/api/runs/{run}/result", headers=self.ah)).status_code, 200)
        for kind in ("messages", "model_calls", "tool_calls"):
            self.assertGreater((await self.client.get(f"/api/runs/{run}/analysis/trace?kind={kind}", headers=self.ah)).json()["total"], 0)
            self.assertEqual((await self.client.get(f"/api/runs/{run}/analysis/trace?kind={kind}", headers=self.bh)).status_code, 404)
        # 检查点引用的新候选在 Redis 丢失后仍能按父任务归属提交。
        other = await submit_run(self.sessions, snapshot, owner_id=self.aid)
        version, _ = await begin_run(self.sessions, other, {})
        store = AnalysisStore(self.sessions, other, version, snapshot["analysis"])
        await store.open()
        self.assertEqual(store.owner_id, self.aid)
        registry = build_analysis_tools(self.sessions, store)
        self.assertEqual(registry.tools["read_news"].execute.__self__.owner_id, self.aid)
        self.assertEqual(SupplementaryCollection(store).catalog()["items"][0]["source_id"], "wire")
        self.assertNotIn("private", [row["source_id"] for row in SupplementaryCollection(store).catalog()["items"]])
        item = NewsItem(channel="feed", source="wire", title="New Nova evidence", url="https://news.example/new",
                        content="New Nova evidence", observed_at=now())
        await store.retain_candidate_evidence([item])
        candidate_id = str(item_identity(item, self.aid))
        state = await store.state()
        self.assertIn(candidate_id, state["evidence"])
        async with store.transaction() as session:
            from src.db.tables import analysis_sessions
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.id == store.session_id).values(
                final_result={"summary": "new", "findings": [{"text": "new", "citations": [{
                    "news_item_id": candidate_id, "quote": "New Nova evidence", "url": str(item.url)}]}], "limitations": []}))
        await store.finish("success", "completed")
        self.assertEqual((await self.client.get(f"/api/news/{candidate_id}", headers=self.ah)).status_code, 200)
        self.assertEqual((await self.client.get(f"/api/news/{candidate_id}", headers=self.bh)).status_code, 404)
        # 补采中断后，恢复复用结果，搜索、读取及最终引用都使用同一用户身份。
        from src.news.collect import collect_result
        from src.db.candidate_cache import CandidateCache
        requests = []
        def respond(request):
            requests.append(str(request.url))
            return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": [{
                "id": "new", "title": item.title, "url": str(item.url), "content_text": item.content}]})
        async def collected(settings, **kwargs):
            kwargs.pop("transport", None)
            return await collect_result(settings, transport=httpx.MockTransport(respond), **kwargs)
        supplement = await submit_run(self.sessions, snapshot, owner_id=self.bid)
        bid = str(item_identity(item, self.bid))
        final = AgentAction(final={"summary": "new", "findings": [{"text": "new", "citations": [{
            "news_item_id": bid, "quote": item.content}]}], "limitations": []})
        model = ScriptedModel(AgentAction(tool_calls=[{"name": "collect_news", "arguments": {
            "source_ids": ["wire"], "query": "Nova"}}]),
            AgentAction(tool_calls=[{"name": "search_news", "arguments": {"query": "New Nova evidence"}}]),
            AgentAction(tool_calls=[{"name": "read_news", "arguments": {"news_item_id": bid}}]), final)
        original = AnalysisStore.tool_result
        async def interrupted(store, call, result, **kwargs):
            if call["name"] == "collect_news":
                raise asyncio.CancelledError()
            return await original(store, call, result, **kwargs)
        hooks = HookRegistry()
        @hooks.on("before_finish")
        async def lose_cache(event):
            await CandidateCache(event.context.analysis_session_id).clear()
        with patch("src.service.collection_service.collect_result", collected):
            with patch.object(AnalysisStore, "tool_result", interrupted):
                with self.assertRaises(asyncio.CancelledError):
                    await execute_run(supplement, session_factory=self.sessions, ai_client=model)
            resumed = await self.client.post(f"/api/runs/{supplement}/resume", headers=self.bh)
            self.assertEqual(resumed.status_code, 202, resumed.text)
            await execute_run(supplement, session_factory=self.sessions, ai_client=model, hooks=hooks)
        self.assertEqual((await require_run(self.sessions, supplement, owner_id=self.bid))["status"], "success")
        self.assertEqual(len(requests), 1)
        self.assertNotEqual(bid, candidate_id)
        self.assertEqual((await self.client.get(f"/api/news/{bid}", headers=self.bh)).status_code, 200)
        self.assertEqual((await self.client.get(f"/api/news/{bid}", headers=self.ah)).status_code, 404)

    async def test_ownership_migration_preserves_system_data_and_blocks_unsafe_downgrade(self):
        # 已存在个人业务数据时，不能将隔离字段静默降级为共享数据。
        await self.seed(self.aid)
        async with self.engine.begin() as connection:
            def downgrade(sync):
                config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
                config.attributes["connection"] = sync
                # 本迁移测试专门验证较早版本的数据保护，先在隔离夹具中清除后来新增的邮箱。
                sync.exec_driver_sql("UPDATE users SET recovery_email=NULL")
                command.stamp(config, "head")
                with self.assertRaisesRegex(RuntimeError, "个人业务数据"):
                    command.downgrade(config, "20261201_13")
            await connection.run_sync(downgrade)
