from uuid import UUID, uuid4
import unittest
from sqlalchemy import update
from src.db.tables import processing_runs
from src.db.database import now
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

    async def test_agent_history(self):
        owner = UUID((await self.register())["id"])
        headers = self.headers(await self.login())
        from src.service.run_service import submit_run
        from src.db.tables import analysis_sessions, events
        from src.db.analysis_store import AnalysisStore
        from src.service.run_service import begin_run
        from test_agent_loop import AgentPostgresTests

        snapshot = AgentPostgresTests().snapshot()
        run = await submit_run(self.sessions, snapshot, owner_id=owner)
        version, _ = await begin_run(self.sessions, run, snapshot)
        store = AnalysisStore(self.sessions, run, version, snapshot["analysis"])
        await store.open()
        analysis = {"title": "<script>报告</script>", "summary": "上期结论", "findings": [], "headings": []}
        event_id = uuid4()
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
            await session.execute(events.insert().values(
                id=event_id, owner_id=owner, title="历史调查", identity={"description": "调查问题"},
                settings={"origin": str(run), "expected_sources": []}, created_at=now(), updated_at=now(),
            ))
        response = await self.client.post("/api/events", headers=headers, json={"investigation_id": str(run)})
        self.assertEqual(response.status_code, 410)
        path = f"/api/events/{event_id}"
        detail = (await self.client.get(path, headers=headers)).json()
        self.assertEqual(detail["history"][0]["analysis"], analysis)
        report = await self.client.get(f"/api/runs/{run}/report", headers=headers)
        self.assertIn("&lt;script&gt;报告", report.text)
        self.assertIn("调查轮次", report.text)
        await self.register("other")
        self.assertEqual(
            (await self.client.get(path, headers=self.headers(await self.login("other")))).status_code, 404
        )
