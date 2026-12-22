"""程序保存相关性取舍、限制分析引用并支持中断恢复；使用隔离数据库和模拟模型。"""
import asyncio
from unittest.mock import patch
from uuid import UUID

from sqlalchemy import select

from src.analysis.settings import AgentSettings
from src.sources.settings import CrawlSettings
from src.analysis.agent.models import AgentAction
from src.llm.client import AISettings
from src.analysis.store import AnalysisStore
from src.analysis.candidate_cache import CandidateCache
from src.db.database import now
from src.news.persistence import save_collected_news
from src.db.tables import analysis_model_calls, analysis_sessions, analysis_tool_calls
from src.news.identity import item_identity
from src.workflow.filter import FilterOutcome
from src.news.models import NewsItem
from src.tasks.runs import begin_run, require_run, resume_run, submit_run
from src.analysis.service import analysis_result
from src.tasks.worker import execute_run
from tests.accounts.test_accounts import AccountDatabaseFixture
from tests.analysis.test_agent_loop import ScriptedModel


class ScreeningTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.owner = UUID((await self.register())["id"])
        self.items = [NewsItem(channel="feed", source="feed", title="Nova " + name,
            url="https://news.example/" + name, content="Nova " + text) for name, text in (
            ("recall", "official recall evidence"), ("sports", "sports update"), ("uncertain", "unverified mention"))]
        await self.seed(self.items, self.owner)
        self.ids = [str(item_identity(item, self.owner)) for item in self.items]

    async def seed(self, items, owner):
        run = await submit_run(self.sessions, {"fixture": "seed"}, owner_id=owner)
        await begin_run(self.sessions, run, {})
        async with self.sessions.begin() as session:
            await save_collected_news(session, run, now(), items, items, [
                FilterOutcome(index=index, status="kept", reason="fixture") for index in range(len(items))])

    def snapshot(self, *, dag=False):
        value = {"execution": {"task_type": "agent", "resolved_mode": "agent"}, "analysis": {
            "question": "调查 Nova 召回", "prompt": "fixture", "screening_protocol": "relevance_v1",
            "news_search_protocol": "terms_v2", "content_output_protocol": "content_only_v1",
            "collection": CrawlSettings(_env_file=None).model_dump(mode="json", exclude={"newsnow": {"headers"}}),
            "ai": AISettings(provider="deepseek", models=["fixture"], max_tokens=512).model_dump(
                mode="json", exclude={"url", "api_key"}),
            "limits": AgentSettings(_env_file=None, runtime={"token_budget": 500000,
                "retry_initial_seconds": 0, "retry_max_seconds": 0}).effective_limits()}}
        if dag:
            value["analysis"]["architecture"] = "plan_execute"
        return value

    def call(self, name, **args):
        return AgentAction(tool_calls=[{"name": name, "arguments": args}])

    def screen(self, *statuses):
        return self.call("screen_news", decisions=[{"news_item_id": key, "status": status,
                         "reason": "与本次调查相关" if status == "keep" else "不相关或仍需确认"}
                         for key, status in zip(self.ids, statuses)])

    def analysis(self, *, deferred=False):
        return {"summary": "发现召回证据", "findings": [{"text": "发现召回证据", "citations": [{
            "news_item_id": self.ids[0], "quote": "official recall evidence"}]}],
            "limitations": ["有一条候选仍待定，未纳入结论"] if deferred else []}

    async def state(self, run):
        async with self.sessions() as session:
            return dict((await session.execute(select(analysis_sessions).where(
                analysis_sessions.c.run_id == run))).mappings().one())

    async def calls(self, run):
        async with self.sessions() as session:
            return [dict(row) for row in (await session.execute(select(analysis_tool_calls).join(analysis_sessions).join(
                analysis_model_calls, analysis_tool_calls.c.model_call_id == analysis_model_calls.c.id).where(
                analysis_sessions.c.run_id == run).order_by(analysis_model_calls.c.started_at, analysis_tool_calls.c.position))).mappings()]

    async def test_dag_rejects_analysis_before_screening_then_reviews_kept_evidence(self):
        snapshot = self.snapshot(dag=True)
        result = AgentAction(task_result={"task_id": "investigate", "analysis": self.analysis(deferred=True)})
        model = ScriptedModel(
            AgentAction(proposal={"reason": "核实召回", "tasks": [{"id": "investigate", "description": "核实召回",
                "depends_on": [], "completion_conditions": ["取得相关原文"]}]}),
            self.call("search_news", query="Nova"), result,
            self.screen("keep", "skip", "defer"), result,
            AgentAction(reflection={"task_id": "investigate", "checks": [{"condition_index": 0, "satisfied": True,
                "explanation": "已取得原文", "citations": self.analysis()["findings"][0]["citations"]}]}),
            AgentAction(final=self.analysis(deferred=True)))
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run, owner_id=self.owner))["status"], "success")
        self.assertEqual(model.calls[2]["investigation"]["screening"]["pending"], 3)
        self.assertIn("validation_feedback", model.calls[3])
        self.assertEqual(model.calls[4]["investigation"]["screening"],
                         {"pending": 0, "keep": 1, "skip": 1, "defer": 1})
        state = await self.state(run)
        self.assertEqual([state["evidence"][key]["screening"]["status"] for key in self.ids],
                         ["keep", "skip", "defer"])
        screen = next(row for row in await self.calls(run) if row["name"] == "screen_news")
        self.assertNotIn("findings", screen["result"])
        report = await analysis_result(self.sessions, run, owner_id=self.owner)
        self.assertEqual(report.sources, [{"news_item_id": self.ids[0],
                                         "title": self.items[0].title, "url": str(self.items[0].url)}])

    async def test_skip_blocks_cached_read_and_same_arguments_can_keep_again(self):
        snapshot = self.snapshot()
        first = self.screen("keep", "skip", "skip")
        model = ScriptedModel(
            self.call("search_news", query="Nova"), first,
            self.call("read_news", news_item_id=self.ids[0]),
            self.call("list_screening", status="keep"),
            self.screen("skip"),
            self.call("read_news", news_item_id=self.ids[0]),
            self.call("list_screening", status="keep"),
            self.screen("keep", "keep"),
            self.call("list_screening", status="keep"),
            self.call("read_news", news_item_id=self.ids[0]),
            AgentAction(final=self.analysis()))
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run, owner_id=self.owner))["status"], "success")
        calls = await self.calls(run)
        reads = [row for row in calls if row["name"] == "read_news"]
        self.assertEqual([row["status"] for row in reads], ["success", "failed", "success"])
        self.assertEqual(reads[1]["result"]["error"], "tool_failed")
        pages = [row["result"]["total"] for row in calls if row["name"] == "list_screening"]
        self.assertEqual(pages, [1, 0, 2])
        state = await self.state(run)
        self.assertEqual(state["evidence"][self.ids[0]]["screening"]["status"], "keep")
        report = await analysis_result(self.sessions, run, owner_id=self.owner)
        self.assertEqual([source["news_item_id"] for source in report.sources], [self.ids[0]])

    async def test_screening_survives_interruption_without_cache_or_reapplication(self):
        snapshot = self.snapshot()
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        model = ScriptedModel(self.call("search_news", query="Nova"), self.screen("keep", "skip", "skip"),
                              AgentAction(final=self.analysis()))
        original = AnalysisStore.tool_result
        async def interrupt(store, call, result, **kwargs):
            if call["name"] == "screen_news":
                raise asyncio.CancelledError()
            return await original(store, call, result, **kwargs)
        with patch.object(AnalysisStore, "tool_result", interrupt):
            with self.assertRaises(asyncio.CancelledError):
                await execute_run(run, session_factory=self.sessions, ai_client=model)
        before = await self.state(run)
        stopped = await analysis_result(self.sessions, run, owner_id=self.owner)
        self.assertIsNone(stopped.analysis)
        self.assertEqual(stopped.sources, [])
        await CandidateCache(before["id"]).clear()
        self.assertEqual(await resume_run(self.sessions, run, owner_id=self.owner), "queued")
        await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run, owner_id=self.owner))["status"], "success")
        after = await self.state(run)
        self.assertEqual(after["evidence"][self.ids[0]]["screening"], before["evidence"][self.ids[0]]["screening"])

    async def test_foreign_candidate_rejected_atomically_and_skipped_citation_repaired(self):
        other = UUID((await self.register("other"))["id"])
        foreign = self.items[0].model_copy(update={"url": "https://news.example/private"})
        await self.seed([foreign], other)
        foreign_id = str(item_identity(foreign, other))
        bad = self.call("screen_news", decisions=[
            {"news_item_id": self.ids[0], "status": "keep", "reason": "相关"},
            {"news_item_id": foreign_id, "status": "keep", "reason": "相关"}])
        snapshot = self.snapshot()
        model = ScriptedModel(self.call("search_news", query="Nova"), bad,
            self.screen("skip", "skip", "skip"), AgentAction(final=self.analysis()),
            self.screen("keep"), AgentAction(final=self.analysis()))
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        await execute_run(run, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run, owner_id=self.owner))["status"], "success")
        self.assertEqual(model.calls[2]["investigation"]["screening"]["pending"], 3)
        self.assertIn("validation_feedback", model.calls[4])
        self.assertNotIn(foreign_id, (await self.state(run))["evidence"])
