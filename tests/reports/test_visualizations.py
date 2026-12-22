"""验证真实样本复算、可视化校验、恢复和最终报告；不调用外部模型。"""
import asyncio
import base64
import hashlib
import re
import unittest
from datetime import timedelta
from unittest.mock import patch
from uuid import UUID, uuid4

from sqlalchemy import select, update

from config.agent_settings import AgentSettings
from config.crawl_settings import CrawlSettings
from src.analysis.agent.models import AgentAction, CompletionIssue
from src.llm.client import AISettings
from src.analysis.store import AnalysisStore, purge_expired_traces
from src.db.database import now
from src.db.tables import analysis_sessions, analysis_tool_calls, news_items
from src.news.identity import item_identity
from src.news.models import NewsItem
from src.analysis.service import analysis_result, build_analysis_tools
from src.reports.render import render_analysis_report, report_csp
from src.tasks.runs import begin_run, resume_run, submit_run
from src.analysis.statistics import calculate
from src.reports.visualization import Visualization
from src.runtime.worker import execute_run
from tests.accounts.test_accounts import AccountDatabaseFixture
from tests.analysis.test_agent_loop import ScriptedModel


class ResolvingModel(ScriptedModel):
    async def call_once(self, *args, **kwargs):
        if callable(self.responses[0]):
            self.responses[0] = await self.responses[0]()
        return await super().call_once(*args, **kwargs)


class StatisticsUnitTests(unittest.TestCase):
    def test_model_cannot_supply_chart_numbers_or_markup_payload(self):
        with self.assertRaises(ValueError):
            Visualization(component="metric", dataset_id="0" * 64, title="样本", value=123)

    def test_dedup_unknown_date_timezone_and_scope(self):
        evidence = {
            "a": {"title": "a", "url": "https://example.org/a", "screening": {"status": "keep"},
                  "screening_input": {"published_at": "2026-12-01T17:00:00Z"}},
            "b": {"title": "b", "url": "https://example.org/b", "screening": {"status": "keep"},
                  "screening_input": {"published_at": None}}}
        dataset = calculate(evidence, ["a", "b"], "published_day")
        self.assertEqual([(r["label"], r["value"]) for r in dataset["rows"]], [("2026-12-02", 1), ("未知日期", 1)])
        self.assertEqual(dataset["dataset_id"], calculate(evidence, ["b", "a"], "published_day")["dataset_id"])
        self.assertIn("不是全网", dataset["scope"])
        for ids in (["a", "a"], ["foreign"], []):
            with self.assertRaises(ValueError):
                calculate(evidence, ids, "total")
        evidence["a"]["screening"]["status"] = "skip"
        with self.assertRaises(ValueError):
            calculate(evidence, ["a"], "total")


class VisualizationTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.owner = UUID((await self.register())["id"])
        self.snapshot = {"execution": {"task_type": "agent", "resolved_mode": "agent"}, "analysis": {
            "question": "调查样本", "prompt": "fixture", "screening_protocol": "relevance_v1",
            "presentation_protocol": "evidence_views_v1", "news_search_protocol": "terms_v2",
            "content_output_protocol": "content_only_v1", "conclusion_protocol": "brief_v1",
            "collection": CrawlSettings(_env_file=None).model_dump(mode="json", exclude={"newsnow": {"headers"}}),
            "ai": AISettings(provider="deepseek", models=["fixture"], max_tokens=512).model_dump(
                mode="json", exclude={"url", "api_key"}),
            "limits": AgentSettings(_env_file=None, runtime={"token_budget": 500000, "completion_retries": 3,
                "retry_initial_seconds": 0, "retry_max_seconds": 0}).effective_limits()}}
        self.run = await submit_run(self.sessions, self.snapshot, owner_id=self.owner)
        # 候选尚未入库，工具交付和最终图表必须复用同一用户身份。
        self.items = [NewsItem(channel="feed", source=source, title="调查 " + source,
            url=f"https://example.org/{source}", content="公告说明了调整范围", published_at=date)
            for source, date in (("alpha", "2026-12-01T00:00:00Z"), ("beta", "2026-12-02T00:00:00Z"))]
        self.ids = [str(item_identity(item, self.owner)) for item in self.items]

    def call(self, name, **args):
        return AgentAction(tool_calls=[{"name": name, "arguments": args}])

    def screen(self, statuses=("keep", "keep")):
        return self.call("screen_news", decisions=[{"news_item_id": key, "status": status, "reason": "相关样本"}
            for key, status in zip(self.ids, statuses)])

    def final(self, dataset_id=None, *, component="bar", indices=None):
        return AgentAction(final={"summary": "结论：样本包含两份公告。\n依据：取得两份原文资料。\n待确认：全网讨论情况。",
            "findings": [{"text": "公告说明调整范围", "citations": [{"news_item_id": self.ids[0], "quote": "公告说明了调整范围"}]}],
            "limitations": ["样本不能代表全网"], "visualizations": [{"component": component, "dataset_id": dataset_id,
                "title": "所选公告的来源分布", "finding_indices": [0] if indices is None else indices}] if dataset_id else []})

    async def prepare(self):
        version, _ = await begin_run(self.sessions, self.run, self.snapshot)
        store = AnalysisStore(self.sessions, self.run, version, self.snapshot["analysis"])
        await store.open()
        await store.retain_candidate_evidence(self.items)
        # execute_run 会重新领取；这里仅准备已有候选快照，并恢复 queued。
        await store.finish("failed", "fixture_prepared")
        await resume_run(self.sessions, self.run, owner_id=self.owner)

    async def dataset(self):
        async with self.sessions() as session:
            return (await session.execute(select(analysis_tool_calls.c.result).join(analysis_sessions).where(
                analysis_sessions.c.run_id == self.run, analysis_tool_calls.c.name == "analyze_evidence",
                analysis_tool_calls.c.status == "success").order_by(analysis_tool_calls.c.finished_at.desc()).limit(1))).scalar_one()

    async def valid_final(self):
        return self.final((await self.dataset())["dataset_id"])

    async def test_dag_statistics_recovery_and_frozen_report_after_trace_expiry(self):
        self.snapshot["analysis"]["architecture"] = "plan_execute"
        # 新建真正带 DAG 快照的任务。
        self.run = await submit_run(self.sessions, self.snapshot, owner_id=self.owner)
        await self.prepare()
        proposal = AgentAction(proposal={"reason": "核对样本", "tasks": [{"id": "inspect", "description": "读取并统计公告",
            "depends_on": [], "completion_conditions": ["有原文与统计"]}]})
        result = AgentAction(task_result={"task_id": "inspect", "analysis": self.final().final.model_dump(mode="json")})
        review = AgentAction(reflection={"task_id": "inspect", "checks": [{"condition_index": 0, "satisfied": True,
            "explanation": "已读取资料", "citations": self.final().final.findings[0].model_dump(mode="json")["citations"]}]})
        model = ResolvingModel(proposal, self.call("search_news", query="调查"), self.screen(),
            self.call("analyze_evidence", news_item_ids=self.ids, group_by="source"), result, review, self.valid_final)
        original = AnalysisStore.tool_result
        async def interrupt(store, call, value, **kwargs):
            outcome = await original(store, call, value, **kwargs)
            if call["name"] == "analyze_evidence":
                raise asyncio.CancelledError()
            return outcome
        with patch.object(AnalysisStore, "tool_result", interrupt):
            with self.assertRaises(asyncio.CancelledError):
                await execute_run(self.run, session_factory=self.sessions, ai_client=model)
        await resume_run(self.sessions, self.run, owner_id=self.owner)
        await execute_run(self.run, session_factory=self.sessions, ai_client=model)
        report = await analysis_result(self.sessions, self.run, owner_id=self.owner)
        self.assertEqual(report.status, "success")
        self.assertEqual(report.presentation["datasets"][0]["sample_size"], 2)
        self.assertEqual({s["news_item_id"] for s in report.sources}, set(self.ids))
        async with self.sessions() as session:
            stored = (await session.execute(select(news_items.c.id).where(news_items.c.owner_id == self.owner))).scalars().all()
        self.assertEqual({str(key) for key in stored}, set(self.ids))
        token = await self.login()
        progress_path = f"/api/runs/{self.run}/analysis/progress"
        progress = (await self.client.get(progress_path, params={"limit": 2},
                                          headers=self.headers(token))).json()
        self.assertEqual(progress["plan"]["tasks"][0]["status"], "completed")
        self.assertEqual(progress["tools"]["total"], 3)
        self.assertEqual(progress["screening"]["keep"], 2)
        self.assertEqual(len(progress["tools"]["items"]), 2)
        tail = (await self.client.get(progress_path, params={"offset": 2},
                                      headers=self.headers(token))).json()
        calls = progress["tools"]["items"] + tail["tools"]["items"]
        self.assertCountEqual([c["name"] for c in calls], ["search_news", "screen_news", "analyze_evidence"])
        for call in calls:
            self.assertNotIn("result", call)
            self.assertNotIn("arguments", call)
            self.assertEqual(call["task_id"], "inspect")
        response = await self.client.get(f"/api/runs/{self.run}/report", headers=self.headers(token))
        self.assertEqual(response.status_code, 200)
        self.assertIn('id="visualization-data"', response.text)
        self.assertLess(response.text.index('id="visualizations"'), response.text.index('id="overview"'))
        self.assertLess(response.text.index('id="visualizations"'), response.text.index('id="brief"'))
        self.assertIn("收录资讯数</dt><dd>2", response.text)
        self.assertIn('<details class="report-details">', response.text)
        script = re.findall(r'<script>([\s\S]*?)</script>', response.text)[0]
        digest = base64.b64encode(hashlib.sha256(script.encode()).digest()).decode()
        self.assertIn("'sha256-" + digest + "'", report_csp())
        await self.register("other")
        foreign = await self.login("other")
        for path in ("result", "report"):
            self.assertEqual((await self.client.get(f"/api/runs/{self.run}/{path}", headers=self.headers(foreign))).status_code, 404)
        async with self.sessions.begin() as session:
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == self.run).values(expires_at=now() - timedelta(days=1)))
        await purge_expired_traces(self.sessions)
        expired = (await self.client.get(progress_path, headers=self.headers(token))).json()
        self.assertIsNone(expired["plan"])
        self.assertTrue(expired["expired"] and expired["report_ready"])
        after = await analysis_result(self.sessions, self.run, owner_id=self.owner)
        self.assertEqual(after.presentation, report.presentation)
        self.assertEqual(render_analysis_report(after, question="调查"), render_analysis_report(report, question="调查"))

    async def test_fabricated_dataset_invalid_component_and_foreign_sample_are_repaired(self):
        await self.prepare()
        async def invalid_component():
            return self.final((await self.dataset())["dataset_id"], component="metric")
        async def invalid_index():
            return self.final((await self.dataset())["dataset_id"], indices=[99])
        model = ResolvingModel(self.call("search_news", query="调查"), self.screen(),
            self.call("analyze_evidence", news_item_ids=[str(uuid4())], group_by="source"),
            self.call("analyze_evidence", news_item_ids=self.ids, group_by="source"),
            self.final("0" * 64), invalid_component, invalid_index, self.valid_final)
        await execute_run(self.run, session_factory=self.sessions, ai_client=model)
        report = await analysis_result(self.sessions, self.run, owner_id=self.owner)
        self.assertEqual(report.status, "success")
        for index in (5, 6, 7):
            self.assertIn("validation_feedback", model.calls[index])
        self.assertEqual(report.presentation["components"][0]["component"], "bar")

    async def test_changed_screening_invalidates_statistics_and_old_tasks_hide_tools(self):
        await self.prepare()
        model = ResolvingModel(self.call("search_news", query="调查"), self.screen(),
            self.call("analyze_evidence", news_item_ids=self.ids, group_by="source"), self.screen(("keep", "skip")),
            self.valid_final, self.final())
        await execute_run(self.run, session_factory=self.sessions, ai_client=model)
        self.assertIn("validation_feedback", model.calls[5])
        report = await analysis_result(self.sessions, self.run, owner_id=self.owner)
        self.assertEqual(report.presentation["components"], [])
        self.assertEqual(len(report.sources), 1)
        snapshot = dict(self.snapshot["analysis"])
        snapshot.pop("presentation_protocol")
        old = AnalysisStore(self.sessions, self.run, 0, snapshot)
        tools = build_analysis_tools(self.sessions, old).tools
        self.assertNotIn("analyze_evidence", tools)
        self.assertNotIn("list_visual_components", tools)
        with self.assertRaises(CompletionIssue):
            await old.validate_action(self.final((await self.dataset())["dataset_id"]))

    async def test_component_composition_and_script_payload_escaping(self):
        await self.prepare()
        async def final_views():
            async with self.sessions() as session:
                rows = (await session.execute(select(analysis_tool_calls.c.result).join(analysis_sessions).where(
                    analysis_sessions.c.run_id == self.run, analysis_tool_calls.c.name == "analyze_evidence",
                    analysis_tool_calls.c.status == "success"))).scalars().all()
            datasets = {value["group_by"]: value["dataset_id"] for value in rows}
            final = self.final().final.model_dump(mode="json")
            final["visualizations"] = [{"component": kind, "dataset_id": datasets[group],
                "title": title, "finding_indices": [0]} for kind, group, title in (
                ("metric", "total", "选取样本总数"), ("line", "published_day", "所选资讯发布时间分布"),
                ("table", "source", '</script><img src=x onerror=alert(1)>'))]
            return AgentAction(final=final)
        model = ResolvingModel(self.call("search_news", query="调查"), self.screen(),
            AgentAction(tool_calls=[{"name": "analyze_evidence", "arguments": {"news_item_ids": self.ids, "group_by": group}}
                                   for group in ("total", "published_day", "source")]), final_views)
        await execute_run(self.run, session_factory=self.sessions, ai_client=model)
        report = await analysis_result(self.sessions, self.run, owner_id=self.owner)
        self.assertEqual(report.status, "success")
        self.assertEqual(len(report.presentation["components"]), 3)
        html = render_analysis_report(report, question="调查")
        self.assertNotIn("<img ", html)
        self.assertIn("\\u003c/script\\u003e", html)
        self.assertEqual(html.count("</script>"), 2)

    async def test_missing_date_rejects_line_and_allows_honest_table(self):
        self.items[1] = self.items[1].model_copy(update={"published_at": None})
        await self.prepare()
        async def bad_line():
            return self.final((await self.dataset())["dataset_id"], component="line")
        async def table():
            return self.final((await self.dataset())["dataset_id"], component="table")
        model = ResolvingModel(self.call("search_news", query="调查"), self.screen(),
            self.call("analyze_evidence", news_item_ids=self.ids, group_by="published_day"), bad_line, table)
        await execute_run(self.run, session_factory=self.sessions, ai_client=model)
        self.assertIn("validation_feedback", model.calls[4])
        report = await analysis_result(self.sessions, self.run, owner_id=self.owner)
        self.assertEqual(report.status, "success")
        self.assertIn("未知日期", [row["label"] for row in report.presentation["datasets"][0]["rows"]])
