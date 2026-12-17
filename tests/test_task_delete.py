"""验证任务单条/批量删除、活动任务取消、归属隔离与业务数据保留。"""
from datetime import timedelta
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

from sqlalchemy import insert, select

from test_accounts import AccountDatabaseFixture
from src.db.database import now
from src.db.tables import (
    analysis_messages, analysis_model_calls, analysis_sessions, analysis_tool_calls,
    collection_observations, device_jobs, event_news, events, news_items,
    processing_errors, processing_runs, report_archives, report_reviews, task_outbox,
    user_devices,
)
from src.service.account_service import token_digest


class TaskDeleteTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.account = await self.register("alice")
        await self.register("bob")
        self.alice = self.headers(await self.login("alice"))
        self.bob = self.headers(await self.login("bob"))
        self.owner = self.account["id"]

    async def make_run(self, owner=None, *, status="success", run_id=None):
        run_id = run_id or uuid4()
        stamp = now()
        snapshot = {"execution": {"task_type": "workflow", "resolved_mode": "workflow"},
                    "filter": {"keyword": {}}}
        async with self.sessions.begin() as session:
            await session.execute(insert(processing_runs).values(
                id=run_id, owner_id=UUID(str(owner or self.owner)), status=status, execution_version=3,
                lease_expires_at=stamp + timedelta(minutes=5), started_at=stamp,
                finished_at=stamp if status not in ("queued", "running") else None,
                config_snapshot=snapshot, summary={}))
            await session.execute(insert(task_outbox).values(
                run_id=run_id, available_at=stamp, pending_since=stamp, dispatch_count=0))
        return run_id

    async def attach_records(self, run_id, owner=None):
        owner = UUID(str(owner or self.owner))
        stamp = now()
        news_id, event_id, session_id = uuid4(), uuid4(), uuid4()
        model_id, turn_id = uuid4(), uuid4()
        device_id = uuid4()
        async with self.sessions.begin() as session:
            await session.execute(insert(news_items).values(
                id=news_id, owner_id=owner, title="保留资讯", url="https://example.org/a",
                normalized_url="https://example.org/a", channel="feed", source_id="wire",
                source_excerpt="", content="body", filter_status="kept", filter_reason="",
                tags=[], last_run_id=run_id, first_seen_at=stamp, last_seen_at=stamp,
                version_summary=""))
            await session.execute(insert(collection_observations).values(
                run_id=run_id, position=1, observed_at=stamp, news_item_id=news_id,
                channel="feed", source_id="wire", filter_status="kept", filter_reason="", tags=[]))
            await session.execute(insert(events).values(
                id=event_id, owner_id=owner, seed_news_id=news_id, title="保留事件",
                identity=None, settings={}, created_at=stamp, updated_at=stamp))
            await session.execute(insert(event_news).values(
                event_id=event_id, news_item_id=news_id, fingerprint="fp", run_id=run_id,
                analyzed_at=stamp, evidence={}, decision={}))
            await session.execute(insert(processing_errors).values(
                run_id=run_id, occurred_at=stamp, stage="fetch", error_type="TimeoutError",
                reason="请求超时"))
            await session.execute(insert(report_reviews).values(
                run_id=run_id, result_hash="hash", verdicts={}, updated_at=stamp))
            await session.execute(insert(analysis_sessions).values(
                id=session_id, run_id=run_id, status="success", next_turn=1, resume_count=0,
                no_progress=0, started_at=stamp, deadline_at=stamp + timedelta(minutes=5),
                expires_at=stamp + timedelta(minutes=5), finished_at=stamp,
                context_summary="", evidence={}, usage={}))
            await session.execute(insert(analysis_messages).values(
                id=uuid4(), session_id=session_id, sequence=1, role="user",
                content={}, created_at=stamp))
            await session.execute(insert(analysis_model_calls).values(
                id=model_id, session_id=session_id, turn_id=turn_id, execution_version=1,
                model="m", status="success", request={}, usage={}, reserved_tokens=0,
                started_at=stamp, finished_at=stamp))
            await session.execute(insert(analysis_tool_calls).values(
                id=uuid4(), session_id=session_id, turn_id=turn_id, model_call_id=model_id,
                position=1, name="read_news", tool_version="1", arguments={},
                idempotency_key="key", status="success", attempts=1, reused=0,
                started_at=stamp, finished_at=stamp))
            await session.execute(insert(user_devices).values(
                id=device_id, user_id=owner, name="device", digest=token_digest(uuid4().hex),
                capabilities=[], authorized=[], login_status={}))
            await session.execute(insert(device_jobs).values(
                id=uuid4(), device_id=device_id, run_id=run_id, version=3, key="job",
                capability="fetch_url", query="https://example.org/a", item_limit=1,
                expires_at=stamp + timedelta(minutes=5)))
        return news_id, event_id, session_id

    async def test_delete_run_removes_execution_records_and_keeps_news_event_report(self):
        run_id = await self.make_run()
        news_id, event_id, session_id = await self.attach_records(run_id)
        with patch("src.service.report_service.get_analysis_report",
                   new=AsyncMock(return_value="<html>archived report</html>")), \
                patch("src.db.candidate_cache.CandidateCache.clear", new=AsyncMock()) as clear:
            deleted = await self.client.delete(f"/api/runs/{run_id}", headers=self.alice)
        self.assertEqual(deleted.status_code, 204, deleted.text)
        clear.assert_awaited_once()
        async with self.sessions() as session:
            for table, column in ((processing_runs, processing_runs.c.id),
                                  (processing_errors, processing_errors.c.run_id),
                                  (task_outbox, task_outbox.c.run_id),
                                  (analysis_sessions, analysis_sessions.c.run_id),
                                  (analysis_messages, analysis_messages.c.session_id),
                                  (analysis_model_calls, analysis_model_calls.c.session_id),
                                  (analysis_tool_calls, analysis_tool_calls.c.session_id),
                                  (device_jobs, device_jobs.c.run_id),
                                  (report_reviews, report_reviews.c.run_id),
                                  (collection_observations, collection_observations.c.run_id)):
                value = session_id if table in (analysis_messages, analysis_model_calls, analysis_tool_calls) else run_id
                count = await session.scalar(select(column).where(column == value).limit(1))
                self.assertIsNone(count, table.name)
            news = (await session.execute(select(news_items).where(news_items.c.id == news_id))).mappings().one()
            self.assertIsNone(news["last_run_id"])
            self.assertEqual(news["title"], "保留资讯")
            self.assertIsNotNone(await session.scalar(select(events.c.id).where(events.c.id == event_id)))
            link = (await session.execute(select(event_news).where(event_news.c.event_id == event_id))).mappings().one()
            self.assertIsNone(link["run_id"])
            self.assertIsNotNone(await session.scalar(select(report_archives.c.html).where(
                report_archives.c.run_id == run_id)))
        report = await self.client.get(f"/api/runs/{run_id}/report", headers=self.alice)
        self.assertEqual(report.status_code, 200, report.text)
        self.assertIn("archived report", report.text)
        # 幂等重复删除与缺失任务不报错。
        again = await self.client.delete(f"/api/runs/{run_id}", headers=self.alice)
        self.assertEqual(again.status_code, 204)
        missing = await self.client.delete(f"/api/runs/{uuid4()}", headers=self.alice)
        self.assertEqual(missing.status_code, 204)

    async def test_delete_active_run_cancels_and_revokes_execution_right(self):
        run_id = await self.make_run(status="running")
        with patch("src.service.report_service.get_analysis_report",
                   side_effect=RuntimeError("no report")), \
                patch("src.db.candidate_cache.CandidateCache.clear", new=AsyncMock()):
            response = await self.client.delete(f"/api/runs/{run_id}", headers=self.alice)
        self.assertEqual(response.status_code, 204, response.text)
        async with self.sessions() as session:
            self.assertIsNone(await session.scalar(select(processing_runs.c.id).where(
                processing_runs.c.id == run_id)))

    async def test_ownership_and_batch_delete(self):
        own = [await self.make_run(), await self.make_run()]
        foreign = await self.make_run(owner=await self._bob_id())
        denied = await self.client.delete(f"/api/runs/{foreign}", headers=self.alice)
        self.assertEqual(denied.status_code, 404)
        mixed = await self.client.post("/api/runs/delete", headers=self.alice,
                                       json={"run_ids": [str(own[0]), str(foreign)]})
        self.assertEqual(mixed.status_code, 404)
        async with self.sessions() as session:
            self.assertIsNotNone(await session.scalar(select(processing_runs.c.id).where(
                processing_runs.c.id == own[0])))
        with patch("src.service.report_service.get_analysis_report",
                   new=AsyncMock(return_value="<html>x</html>")), \
                patch("src.db.candidate_cache.CandidateCache.clear", new=AsyncMock()):
            result = await self.client.post("/api/runs/delete", headers=self.alice,
                                            json={"run_ids": list(map(str, own))})
        self.assertEqual(result.status_code, 200, result.text)
        self.assertEqual(set(result.json()["deleted"]), set(map(str, own)))
        repeated = await self.client.post("/api/runs/delete", headers=self.alice,
                                          json={"run_ids": list(map(str, own))})
        self.assertEqual(repeated.status_code, 200)
        self.assertEqual(repeated.json()["deleted"], [])
        # 跨用户尝试不能删除对方任务。
        denied_batch = await self.client.request("DELETE", "/api/runs", headers=self.bob,
                                                 json={"run_ids": [str(foreign)]})
        self.assertEqual(denied_batch.status_code, 200)
        async with self.sessions() as session:
            self.assertIsNone(await session.scalar(select(processing_runs.c.id).where(
                processing_runs.c.id == foreign)))

    async def _bob_id(self):
        response = await self.client.get("/api/me", headers=self.bob)
        return response.json()["id"]
