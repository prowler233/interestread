"""验证报告引用、HTML 转义及真实认证接口；不调用模型。"""
import unittest
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from uuid import UUID, uuid4

from sqlalchemy import update

from config.agent_settings import AgentSettings
from src.analysis.agent.models import AgentAction, AnalysisResult, CompletionIssue
from src.analysis.store import AnalysisStore
from src.db.tables import analysis_sessions
from src.news.identity import item_identity
from src.news.models import NewsItem
from src.reports.render import render_analysis_report
from src.tasks.runs import begin_run, submit_run
from src.analysis.service import analysis_result
from src.llm.client import AISettings
from src.runtime.worker import execute_run
from src.reports.conclusion import brief_rows, validate_brief_summary
from tests.analysis.test_agent_loop import ScriptedModel
from tests.accounts.test_accounts import AccountDatabaseFixture


class ReportParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids, self.links = [], []
    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if "id" in attrs:
            self.ids.append(attrs["id"])
        if tag == "a":
            self.links.append(attrs.get("href", ""))


class ReportUnitTests(unittest.TestCase):
    def test_data_first_with_partial_domain_coverage_and_legacy_summary(self):
        sources = [{"news_item_id": str(uuid4()), "title": "资料", "url": url} for url in
                   ("https://A.example/1", "https://a.example/2", "https://b.example/3", "", "https://unused.example")]
        citations = [{"news_item_id": item["news_item_id"], "quote": "原文"} for item in sources[:4]]
        result = AnalysisResult(run_id=uuid4(), analysis_session_id=None, status="success", termination_reason=None,
            analysis={"summary": "旧版完整结论" * 20, "findings": [
                {"text": "发现", "citations": citations}, {"text": "补充", "citations": citations[:1]}],
                "limitations": []}, sources=sources)
        html = render_analysis_report(result, question="分布如何？")
        self.assertIn("引用资料（篇）</dt><dd>4", html)
        self.assertIn("已识别域名</dt><dd>2", html)
        self.assertIn("单一域名最高占比</dt><dd>50.0%", html)
        self.assertIn("有 1 篇无法识别域名", html)
        self.assertIn('<meter min="0" max="4" value="2">', html)
        self.assertLess(html.index('id="overview"'), html.index("<details><summary>展开完整结论"))
        self.assertNotIn("unused.example", html)

    def test_plain_text_escaping_reference_dedup_and_anchor_targets(self):
        identity = str(uuid4())
        result = AnalysisResult(run_id=uuid4(), analysis_session_id=None, status="partial", termination_reason="unresolved",
            analysis={"summary": '<script>alert("summary")</script>', "findings": [
                {"text": "第一项 <img src=x onerror=alert(1)>", "citations": [{"news_item_id": identity, "quote": "<证据>"}]},
                {"text": "第二项", "citations": [{"news_item_id": identity, "quote": "同一来源"}]}],
                "limitations": ["<尚待验证>"]},
            sources=[{"news_item_id": identity, "title": "<来源标题>", "url": "javascript:alert(1)"},
                     {"news_item_id": str(uuid4()), "title": "未引用来源", "url": "https://example.org/unused"}])
        html = render_analysis_report(result, question="<调查问题>", generated_at=datetime(2026, 12, 2, tzinfo=UTC))
        self.assertIn("&lt;调查问题&gt;", html)
        self.assertIn("&lt;script&gt;", html)
        self.assertNotIn("<script>", html)
        self.assertNotIn("<img ", html)
        self.assertNotIn('href="javascript:', html)
        self.assertNotIn("未引用来源", html)
        self.assertIn("部分完成", html)
        self.assertIn("UTC+08:00", html)
        parser = ReportParser()
        parser.feed(html)
        self.assertEqual(parser.ids.count("source-1"), 1)
        self.assertEqual(len(parser.ids), len(set(parser.ids)))
        self.assertTrue(all(link[1:] in parser.ids for link in parser.links if link.startswith("#")))

    def test_brief_conclusion_rejects_verbose_or_unstructured_output(self):
        valid = AgentAction(final={"summary": "结论：暂时无法确认。\n依据：只有一份说明。\n待确认：实际执行范围。",
                                   "findings": [], "limitations": ["证据有限"]}).final
        validate_brief_summary(valid)
        self.assertEqual([label for label, _ in brief_rows(valid.summary)], ["结论", "依据", "待确认"])
        for value in ("一大段没有明确格式的文字", "结论：\n依据：材料不足\n待确认：范围",
                      "结论：" + "长" * 81 + "\n依据：说明\n待确认：范围"):
            with self.assertRaises(CompletionIssue):
                validate_brief_summary(valid.model_copy(update={"summary": value}))

    def test_no_evidence_renders_honest_empty_sections(self):
        result = AnalysisResult(run_id=uuid4(), analysis_session_id=None, status="partial", termination_reason="insufficient_evidence",
            analysis={"summary": "证据不足", "findings": [], "limitations": ["未取得原文"]})
        html = render_analysis_report(result, question="待调查事件")
        self.assertIn("暂无实际引用的参考来源", html)
        self.assertIn("未取得原文", html)
        self.assertNotIn('id="source-1"', html)


class ReportAPITests(AccountDatabaseFixture):
    async def test_model_revises_long_summary_and_report_displays_three_rows(self):
        owner = UUID((await self.register())["id"])
        snapshot = {"execution": {"task_type": "agent", "resolved_mode": "agent"}, "analysis": {
            "question": "示例调查", "prompt": "fixture", "conclusion_protocol": "brief_v1",
            "ai": AISettings(provider="deepseek", models=["fixture"], max_tokens=512).model_dump(
                mode="json", exclude={"url", "api_key"}),
            "limits": AgentSettings(_env_file=None, runtime={"retry_initial_seconds": 0,
                "retry_max_seconds": 0}).effective_limits()}}
        summary = "结论：目前无法确认。\n依据：未取得可引用原文。\n待确认：事件是否实际发生。"
        model = ScriptedModel(
            AgentAction(final={"summary": "一大段自由格式的说明", "findings": [], "limitations": ["证据不足"]}),
            AgentAction(final={"summary": summary, "findings": [], "limitations": ["证据不足"]}))
        run = await submit_run(self.sessions, snapshot, owner_id=owner)
        from src.telemetry.tracing import trace_headers, trace_id
        from src.runtime.worker import dispatch_one
        headers = {}

        async def publish(run_id):
            self.assertEqual(run_id, run)
            headers.update(trace_headers())

        self.assertTrue(await dispatch_one(self.sessions, publish))
        await execute_run(run, session_factory=self.sessions, ai_client=model, headers=headers)
        self.assertIn("validation_feedback", model.calls[1])
        result = await analysis_result(self.sessions, run, owner_id=owner)
        self.assertEqual(result.analysis.summary, summary)
        token = await self.login()
        response = await self.client.get(f"/api/runs/{run}/report", headers=self.headers(token))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.text.count('class="conclusion-row"'), 3)
        self.assertIn("<dt>待确认</dt>", response.text)
        self.assertLess(response.text.index('id="brief"'), response.text.index('<details class="report-details">'))
        trace = await self.client.get(f"/api/runs/{run}/diagnostics", headers=self.headers(token))
        self.assertEqual(trace.status_code, 200)
        self.assertEqual(trace.json()["trace_id"], trace_id(run))
        for suffix in ("", "/analysis/trace"):
            status = await self.client.get(f"/api/runs/{run}{suffix}", headers=self.headers(token))
            self.assertEqual(status.json()["trace_id"], trace_id(run))
        self.assertNotIn("system_prompt", trace.text)
        self.assertNotIn("一大段自由格式", trace.text)
        progress_path = f"/api/runs/{run}/analysis/progress"
        progress = await self.client.get(progress_path, headers=self.headers(token))
        self.assertTrue(progress.json()["report_ready"])
        self.assertNotIn("fixture", progress.text)
        self.assertEqual(trace.json()["status"], result.status)
        self.assertEqual(trace.json()["items"][0]["stage"], "model_validation")
        self.assertEqual(trace.json()["items"][0]["error_type"], "CompletionIssue")
        async with self.sessions.begin() as session:
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run)
                .values(expires_at=datetime.now(UTC) - timedelta(seconds=1)))
        expired = (await self.client.get(f"/api/runs/{run}/diagnostics", headers=self.headers(token))).json()
        after = (await self.client.get(progress_path, headers=self.headers(token))).json()
        self.assertTrue(after["expired"] and after["report_ready"])
        self.assertIsNone(after["tools"])
        self.assertEqual(after["retained"], [])
        self.assertTrue(expired["trace_expired"])
        self.assertEqual(expired["items"], [])

    async def test_diagnostics_before_session_open(self):
        from unittest.mock import patch
        owner = UUID((await self.register())["id"])
        snapshot = {"execution": {"resolved_mode": "agent"}, "analysis": {"limits": {}}}
        run = await submit_run(self.sessions, snapshot, owner_id=owner)
        with patch("src.analysis.service.purge_expired_traces", side_effect=TimeoutError("secret")):
            await execute_run(run, session_factory=self.sessions)
        response = await self.client.get(f"/api/runs/{run}/diagnostics", headers=self.headers(await self.login()))
        self.assertNotIn("secret", response.text)
        self.assertEqual(response.json()["items"][0]["stage"], "trace_cleanup")
        self.assertEqual(response.json()["status"], "failed")

    async def test_report_reads_saved_analysis_downloads_and_preserves_owner_scope(self):
        owner = UUID((await self.register())["id"])
        token = await self.login()
        snapshot = {"execution": {"task_type": "agent", "resolved_mode": "agent"}, "analysis": {
            "question": "示例事件的调查结论是什么？", "limits": AgentSettings(_env_file=None).effective_limits()}}
        run = await submit_run(self.sessions, snapshot, owner_id=owner)
        progress_path = f"/api/runs/{run}/analysis/progress"
        queued = (await self.client.get(progress_path, headers=self.headers(token))).json()
        self.assertEqual(queued["status"], "queued")
        self.assertIsNone(queued["plan"])
        version, _ = await begin_run(self.sessions, run, snapshot)
        store = AnalysisStore(self.sessions, run, version, snapshot["analysis"])
        await store.open()
        item = NewsItem(channel="feed", source="fixture", title="示例来源：原始公告",
                        url="https://example.org/notice?a=1&b=2", content="示例公告的原文证据")
        await store.retain_candidate_evidence([item])
        identity = str(item_identity(item, owner))
        evidence = (await store.state())["evidence"]
        evidence[identity]["screening"] = {"status": "keep", "reason": "不应透传"}
        async with self.sessions.begin() as session:
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run).values(
                evidence=evidence, plan_state={"phase": "executing", "tasks": [{"id": "T1",
                    "description": "检查公告", "status": "running", "result": "不应透传"}]}))
        live = await self.client.get(progress_path, headers=self.headers(token))
        self.assertEqual(live.json()["plan"]["tasks"][0]["description"], "检查公告")
        self.assertEqual(live.json()["retained"][0]["news_item_id"], identity)
        self.assertEqual(live.json()["screening"]["keep"], 1)
        self.assertNotIn("不应透传", live.text)
        self.assertNotIn(item.content, live.text)
        analysis = {"summary": "已核实公告内容", "findings": [{"text": "公告包含调整信息", "citations": [
            {"news_item_id": identity, "quote": item.content}]}], "limitations": []}
        async with self.sessions.begin() as session:
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.id == store.session_id).values(
                final_result=analysis))
        await store.finish("success", "completed")
        preview = f"/api/runs/{run}/report/preview"
        await self.client.post("/api/auth/web-login", json=self.credentials(), headers={"X-InterestRead": "web"})
        frame = {"Sec-Fetch-Site": "same-origin", "Sec-Fetch-Dest": "iframe"}
        embedded = await self.client.get(preview, headers=frame)
        self.assertEqual(embedded.status_code, 200)
        self.assertIn("frame-ancestors 'self'", embedded.headers["content-security-policy"])
        self.assertEqual((await self.client.get(preview, headers={**frame,"Sec-Fetch-Site":"cross-site"})).status_code, 401)
        self.assertEqual((await self.client.get(progress_path, headers=frame)).status_code, 401)
        response = await self.client.get(f"/api/runs/{run}/report", headers=self.headers(token))
        self.assertEqual(response.status_code, 200, response.text)
        self.assertIn("text/html", response.headers["Content-Type"])
        self.assertEqual(response.headers["Cache-Control"], "no-store")
        self.assertIn("default-src 'none'", response.headers["Content-Security-Policy"])
        self.assertIn(snapshot["analysis"]["question"], response.text)
        self.assertIn(item.title, response.text)
        self.assertIn("https://example.org/notice?a=1&amp;b=2", response.text)
        download = await self.client.get(f"/api/runs/{run}/report?download=true", headers=self.headers(token))
        self.assertIn(f"interestread-{run}.html", download.headers["Content-Disposition"])
        self.assertEqual(download.text, response.text)
        path = f"/api/runs/{run}/evaluation"
        headers = self.headers(token)
        initial = (await self.client.get(path, headers=headers)).json()
        self.assertEqual(initial["cited_items_per_finding"], [1])
        self.assertEqual(initial["meeting_citation_target"], 0)
        self.assertIsNone(initial["review_counts"])
        body = {"result_hash": initial["result_hash"], "answered": True, "verdicts": ["supported"]}
        for changes, status in [({"result_hash": "0" * 64}, 409), ({"verdicts": []}, 409),
                                ({"owner_id": str(owner)}, 422), ({"verdicts": ["made_up"]}, 422)]:
            self.assertEqual((await self.client.put(path, headers=headers, json=body | changes)).status_code, status)
        saved = await self.client.put(path, headers=headers, json=body)
        self.assertEqual(saved.json()["review_counts"]["supported"], 1)
        self.assertEqual((await self.client.get(path, headers=headers)).json(), saved.json())
        rendered = await self.client.get(f"/api/runs/{run}/report", headers=headers)
        self.assertIn("原文支持", rendered.text)
        self.assertIn("1/1 · 100%", rendered.text)
        await self.register("other")
        other = await self.login("other")
        for headers, expected in ((self.headers(other), 404), (self.headers("shared-business-key"), 404), ({}, 401)):
            self.assertEqual((await self.client.get(progress_path, headers=headers)).status_code, expected)
            self.assertEqual((await self.client.get(preview, headers=headers)).status_code,
                             404 if headers == self.headers(other) else 401)
            self.assertEqual((await self.client.get(f"/api/runs/{run}/report", headers=headers)).status_code, expected)
            self.assertEqual((await self.client.get(path, headers=headers)).status_code, expected)
            self.assertEqual((await self.client.get(f"/api/runs/{run}/diagnostics", headers=headers)).status_code, expected)
        self.assertEqual((await self.client.put(path, headers=self.headers(other), json=body)).status_code, 404)
        from alembic import command
        from alembic.config import Config
        def check_downgrade(sync):
            config = Config("alembic.ini")
            config.attributes["connection"] = sync
            # 本迁移测试专门验证较早版本的数据保护，先在隔离夹具中清除后来新增的邮箱。
            sync.exec_driver_sql("UPDATE users SET recovery_email=NULL")
            command.stamp(config, "head")
            with self.assertRaisesRegex(RuntimeError, "存在报告复核记录"):
                # 预期中的降级失败也要回滚先前已执行的迁移，后续接口继续使用最新结构。
                with sync.begin_nested():
                    command.downgrade(config, "20261204_16")
        async with self.engine.begin() as connection:
            await connection.run_sync(check_downgrade)
        pending = await submit_run(self.sessions, snapshot, owner_id=owner)
        self.assertEqual((await self.client.get(f"/api/runs/{pending}/report", headers=self.headers(token))).status_code, 409)
        workflow = await submit_run(self.sessions, {"execution": {"task_type": "workflow", "resolved_mode": "workflow"}},
                                    owner_id=owner)
        self.assertEqual((await self.client.get(f"/api/runs/{workflow}/report", headers=self.headers(token))).status_code, 409)
