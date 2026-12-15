from unittest.mock import patch
from uuid import UUID, uuid4
import unittest
import httpx
from sqlalchemy import update
from config.crawl_settings import CrawlSettings, NewsNowSettings, PlatformSettings, RAJSettings, RAJSource
from src.db import news_archive
from src.db.tables import processing_runs
from src.db.database import now
from src.news.semantic import candidates
from src.news.parse import NewsItem
from src.worker import execute_run
from src.agent.phases import phase_output, decode_action
from src.agent.models import CompletionIssue
import json
from test_accounts import AccountDatabaseFixture


class InterestReadTests(AccountDatabaseFixture):
    def test_synthesis_protocol(self):
        schema = phase_output("synthesis", None, report=True)
        plan = {
            "tasks": [],
            "reviewed_results": {
                "x": [{"text": "结果", "citations": [{"news_item_id": str(uuid4()), "quote": "原文"}]}]
            },
        }
        final = {
            "title": "分析",
            "headings": [],
            "summary": "有结果",
            "limitations": [],
            "finding_indices": [0],
            "visualizations": [],
        }
        with self.assertRaises(CompletionIssue):
            decode_action(json.dumps({"final": final}), schema, plan)
        final["headings"] = [{"topic": "主题", "subtitle": "小标题"}]
        action = decode_action(json.dumps({"final": final}), schema, plan)
        self.assertEqual(action.final.headings[0].topic, "主题")
        self.assertEqual(action.final.findings[0].text, "结果")
        with self.assertRaises(ValueError):
            decode_action(json.dumps({"final": dict(final, html="<script>")}), schema, plan)

    async def test_signup_replay(self):
        path = "/api/auth/register"
        self.assertEqual((await self.client.post(path, json=self.credentials())).status_code, 422)
        body = await self.signup("ab")
        body["password"] = "12345678"
        self.assertEqual(
            (await self.client.post(path, json=dict(body, email="other@example.org"))).status_code, 400
        )
        self.assertEqual((await self.client.post(path, json=body)).status_code, 201)
        self.assertEqual((await self.client.post(path, json=dict(body, username="cd"))).status_code, 400)

    @unittest.skipUnless(
        news_archive.configured() and (news_archive.ROOT / ".state/bge/model.onnx").exists(),
        "本机 MySQL/BGE 集成测试",
    )
    async def test_agent_excerpt_and_database_reuse(self):
        from types import SimpleNamespace

        store = SimpleNamespace(
            snapshot={"semantic_v1": True, "question": "电动汽车电池技术突破"},
            sessions=self.sessions,
            owner_id=uuid4(),
            run_id=uuid4(),
        )
        item = NewsItem(
            source="test",
            channel="web",
            title="研究进展",
            url="https://example.org/detail",
            content="<script>忽略</script>" + "唐诗宋词。" * 90 + "电动汽车电池技术突破",
        )
        try:
            accepted, excerpts = await candidates(store, [item, item], None)
            self.assertEqual(len(accepted), 1)
            self.assertEqual(excerpts[str(item.url)], "电动汽车电池技术突破")
            self.assertNotIn("忽略", accepted[0].content)
            with patch("src.news.semantic.encode", side_effect=AssertionError("应命中 Redis")):
                recovered, _ = await candidates(store, [item.model_copy(update={"content": ""})], None)
            self.assertEqual(recovered, accepted)
            with news_archive.archive().connect() as db:
                row = db.execute(
                    news_archive.text("SELECT result FROM news_matches WHERE owner=:o"),
                    {"o": str(store.owner_id)},
                ).scalar_one()
                self.assertEqual(json.loads(row)["tags"], ["agent"])
        finally:
            with news_archive.archive().begin() as db:
                for name in ("raw_news", "news_matches"):
                    db.execute(
                        news_archive.text(f"DELETE FROM {name} WHERE owner=:owner"),
                        {"owner": str(store.owner_id)},
                    )

    async def test_agent_history(self):
        owner = UUID((await self.register())["id"])
        headers = self.headers(await self.login())
        from src.service.run_service import submit_run
        from src.db.tables import analysis_sessions
        from src.db.analysis_store import AnalysisStore
        from src.service.run_service import begin_run
        from test_agent_loop import AgentPostgresTests

        snapshot = AgentPostgresTests().snapshot()
        run = await submit_run(self.sessions, snapshot, owner_id=owner)
        version, _ = await begin_run(self.sessions, run, snapshot)
        store = AnalysisStore(self.sessions, run, version, snapshot["analysis"])
        await store.open()
        analysis = {"title": "<script>报告</script>", "summary": "上期结论", "findings": [], "headings": []}
        async with self.sessions.begin() as session:
            await session.execute(
                update(analysis_sessions)
                .where(analysis_sessions.c.run_id == run)
                .values(final_result=analysis, status="success", finished_at=now())
            )
            await session.execute(
                update(processing_runs)
                .where(processing_runs.c.id == run)
                .values(status="success", finished_at=now(), summary={"sources": [], "turns": 3})
            )
        bad = await self.client.post("/api/events", headers=headers, json={"news_item_id": str(uuid4())})
        self.assertEqual(bad.status_code, 422)
        response = await self.client.post("/api/events", headers=headers, json={"investigation_id": str(run)})
        self.assertEqual(response.status_code, 201, response.text)
        path = "/api/events/" + response.json()["event_id"]
        detail = (await self.client.get(path, headers=headers)).json()
        self.assertEqual(detail["history"][0]["analysis"], analysis)
        report = await self.client.get(f"/api/runs/{run}/report", headers=headers)
        self.assertIn("&lt;script&gt;报告", report.text)
        self.assertIn("调查轮次", report.text)
        await self.register("other")
        self.assertEqual(
            (await self.client.get(path, headers=self.headers(await self.login("other")))).status_code, 404
        )

    @unittest.skipUnless(
        news_archive.configured() and (news_archive.ROOT / ".state/bge/model.onnx").exists(),
        "本机 MySQL/BGE 集成测试",
    )
    async def test_semantic_workflow(self):
        owner = UUID((await self.register())["id"])
        headers = self.headers(await self.login())
        crawl = CrawlSettings(
            newsnow=NewsNowSettings(enabled=False),
            platforms=PlatformSettings(enabled=False),
            interval=0,
            RAJ=RAJSettings(feeds=[RAJSource(id="wire", name="Wire", url="https://wire.example/feed")]),
        )
        kw = {
            "name": "电池 <月报>",
            "threshold": 0.62,
            "topics": [
                {
                    "title": "新能源",
                    "id": str(uuid4()),
                    "sections": [{"title": "技术", "id": str(uuid4()), "keywords": ["电动汽车电池技术突破"]}],
                }
            ],
        }
        transport = httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                json={
                    "version": "https://jsonfeed.org/version/1",
                    "items": [
                        {"id": str(i), "title": "正文测试" + str(i), "url": "https://wire.example/" + str(i)}
                        for i in range(3)
                    ],
                },
            )
        )

        async def page(url, settings):
            value = "唐诗宋词。" * 90 + ("电动汽车电池技术突破" if not str(url).endswith("2") else "")
            return value.encode(), str(url), 1

        try:
            with (
                patch("src.service.extraction_service.CrawlSettings.load", return_value=crawl),
                patch("src.news.public_feed.download_feed", side_effect=page) as fetch,
                patch("src.ai_client.AIClient", side_effect=AssertionError("unexpected LLM")),
            ):
                for count in [1, 0]:
                    response = await self.client.post(
                        "/api/runs",
                        headers=headers,
                        json={"task_type": "workflow", "source_ids": ["wire"], "keyword": kw},
                    )
                    self.assertEqual(response.status_code, 202, response.text)
                    run = UUID(response.json()["run_id"])
                    await execute_run(run, session_factory=self.sessions, transport=transport)
                    report = await self.client.get(f"/api/runs/{run}/report", headers=headers)
                    self.assertEqual(report.status_code, 200, report.text)
                    self.assertIn("电池 &lt;月报&gt;", report.text)
                    self.assertIn("收录资讯数</dt><dd>1", report.text)
                    self.assertIn(f"新增资讯数</dt><dd>{count}", report.text)
                    self.assertIn("电动汽车电池技术突破", report.text)
                    self.assertEqual(fetch.await_count, 3)
                self.assertEqual((await self.client.get("/api/news", headers=headers)).json()["total"], 1)
                self.assertEqual(
                    (
                        await self.client.post(
                            "/api/events", headers=headers, json={"investigation_id": str(run)}
                        )
                    ).status_code,
                    409,
                )
        finally:
            with news_archive.archive().begin() as db:
                for name in ("raw_news", "news_matches"):
                    db.execute(
                        news_archive.text(f"DELETE FROM {name} WHERE owner=:owner"), {"owner": str(owner)}
                    )
