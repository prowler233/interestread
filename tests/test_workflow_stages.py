"""分阶段执行只用隔离数据库与模拟设备，不依赖常驻 Celery。"""
import asyncio
from datetime import timedelta
from unittest.mock import patch

from sqlalchemy import select, update

from config.api_settings import QueueSettings
from src.db.database import ExecutionLost, guard, now
from src.db.tables import task_outbox, device_jobs, processing_runs
from src.service.run_service import cancel_run, get_run_record, reconcile_runs, workflow_progress
from src.worker import execute_run, dispatch_one
from test_local_collection_streaming import LocalStreamingFixture


class WorkflowStages(LocalStreamingFixture):
    async def step(self, run):
        await asyncio.wait_for(execute_run(run, session_factory=self.sessions, staged=True), 4)
        return await get_run_record(self.sessions, run, owner_id=self.owner)

    async def claim(self):
        job = (await self.exchange({})).json()
        self.assertIn("claim", job)
        return job

    async def reply(self, job, items):
        payload = {k: job[k] for k in ("job_id", "claim", "run_id", "execution_version")}
        if job.get("url"):
            payload["url"] = job["url"]
        return (await self.exchange(dict(payload, items=items, ok=True))).json()

    async def test_wait_handoff_early_batch_and_dedup(self):
        run = await self.create_workflow({}, ("wire", "other"))
        first = await self.step(run)
        self.assertEqual(first["summary"]["progress"]["phase"], "waiting_device")
        published = []

        async def send(uid):
            published.append(uid)

        self.assertFalse(await dispatch_one(self.sessions, send))
        self.assertEqual((await self.step(run))["execution_version"], first["execution_version"])
        async with self.sessions.begin() as session:
            with self.assertRaises(ExecutionLost):
                await guard(session, run, first["execution_version"] - 1)
        a, b = await self.claim(), await self.claim()
        items = [{"title": str(i), "url": f"https://news.example/stage-{i}"} for i in range(2)]
        self.assertTrue((await self.reply(a, items))["accepted"])
        self.assertEqual(await self.reply(a, items), {})
        self.assertTrue(await dispatch_one(self.sessions, send))
        self.assertEqual(published, [run])
        await self.step(run)
        slow, fast = await self.claim(), await self.claim()
        self.assertTrue(await self.reply(fast, [{"title": "quick", "url": fast["url"], "content": "body"}]))
        await self.step(run)
        p = (await workflow_progress(self.sessions, self.owner))["active"][str(run)]
        self.assertEqual((p["filtered"], p["stored"]), (1, 1))
        self.assertTrue(await self.reply(b, []))
        self.assertTrue(await self.reply(slow, [{"title": "slow", "url": slow["url"], "content": "body"}]))
        final = await self.step(run)
        self.assertEqual(final["status"], "success")
        self.assertEqual(final["summary"]["filter"]["kept"], 2)
        self.assertEqual(final["summary"]["sources"], 2)
        async with self.sessions() as session:
            self.assertIsNone(await session.scalar(select(task_outbox.c.workflow).where(task_outbox.c.run_id == run)))

    async def test_timeout_recovery_and_cancel(self):
        run = await self.create_workflow({})
        await self.step(run)
        job = await self.claim()
        async with self.sessions.begin() as session:
            expired = now() - timedelta(seconds=1)
            await session.execute(update(device_jobs).where(device_jobs.c.run_id == run).values(expires_at=expired))
            await session.execute(update(processing_runs).where(processing_runs.c.id == run).values(lease_expires_at=expired))
            await session.execute(update(task_outbox).where(task_outbox.c.run_id == run).values(available_at=expired))
        self.assertEqual((await reconcile_runs(self.sessions, QueueSettings())).recovered, 1)
        self.assertEqual((await self.step(run))["status"], "failed")
        self.assertFalse(await self.reply(job, []))
        other = await self.create_workflow({})
        await self.step(other)
        late = await self.claim()
        self.assertTrue(await cancel_run(self.sessions, other, owner_id=self.owner))
        self.assertFalse(await self.reply(late, []))
        self.assertEqual((await self.step(other))["status"], "cancelled")

    async def test_bounded_body_window_recovery_and_concurrent_callbacks(self):
        self.crawl.local_fetch_window = 3
        run = await self.create_workflow({})
        await self.step(run)
        source = await self.claim()
        await self.reply(source, [{"title": str(i), "url": f"https://news.example/page-{i}"} for i in range(7)])
        await self.step(run)
        jobs = [await self.claim() for _ in range(3)]
        self.assertEqual((await self.exchange({})).json(), {})
        # 领取后崩溃，过期执行权应回收，已领取的设备请求仍只回传一次。
        await self.reply(jobs[0], [{"title": "a", "url": jobs[0]["url"], "content": "first"}])
        from src.service.run_service import begin_run
        old, _ = await begin_run(self.sessions, run, {})
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == run).values(
                lease_expires_at=now() - timedelta(seconds=1)))
        self.assertEqual((await reconcile_runs(self.sessions, QueueSettings())).recovered, 1)
        await self.step(run)
        async with self.sessions.begin() as session:
            with self.assertRaises(ExecutionLost):
                await guard(session, run, old)
        jobs = jobs[1:] + [await self.claim()]
        for _ in range(2):
            receipts = await asyncio.gather(*(self.reply(job, [
                {"title": "b", "url": job["url"], "content": "body"}]) for job in jobs))
            self.assertTrue(all(reply.get("accepted") for reply in receipts))
            row = await self.step(run)
            if row["status"] == "running":
                jobs = [await self.claim() for _ in range(3)]
        self.assertEqual(row["status"], "success")
        self.assertEqual(row["summary"]["stored_unique_identities"], 7)

    async def test_platform_queries_are_not_repeated(self):
        self.crawl.platforms.enabled = True
        await self.exchange({"capabilities": ["zhihu search"], "login_status": {"zhihu search": "logged_in"}})
        granted = await self.client.put("/api/me/devices/" + self.device_id, headers=self.web_headers,
                                        json={"authorized": ["zhihu search"]})
        self.assertEqual(granted.status_code, 204)
        source = "device-" + self.device_id.replace("-", "") + "-zhihu.search"
        with patch("src.news.filter.split_terms", return_value=["A", "B"]):
            run = await self.create_workflow({"include": ["KEEP"]}, (source,))
            await self.step(run)
            for query in ("A", "B"):
                job = await self.claim()
                self.assertEqual(job["query"], query)
                await self.reply(job, [{"title": "KEEP", "url": "https://example.org/" + query, "content": "KEEP"}])
                row = await self.step(run)
        self.assertEqual(row["status"], "success")
        self.assertEqual(row["summary"]["stored_unique_identities"], 2)
        self.assertEqual(row["source_results"][0]["valid_count"], 2)

    async def test_crash_after_device_dispatch_before_first_handoff(self):
        from src.service.run_service import begin_run
        from src.service.workflow_stage_service import WorkflowStage, current_stage, DevicePending
        from src.service.device_service import local_execution, request_local_http_collect
        run = await self.create_workflow({})
        version, _ = await begin_run(self.sessions, run, {})
        stage = await WorkflowStage.load(self.sessions, run, version, 8)
        token = current_stage.set(stage)
        try:
            with local_execution(self.sessions, run, version, "workflow"), self.assertRaises(DevicePending):
                await request_local_http_collect(self.crawl, self.crawl.RAJ.feeds[0])
        finally:
            current_stage.reset(token)
        claimed = await self.claim()
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == run).values(
                lease_expires_at=now() - timedelta(seconds=1)))
        await reconcile_runs(self.sessions, QueueSettings())
        await self.step(run)
        self.assertFalse((await self.exchange({})).json())
        self.assertTrue(await self.reply(claimed, [{"title": "ok", "url": "https://news.example/x", "content": "ok"}]))
        self.assertEqual((await self.step(run))["status"], "success")

    async def test_result_before_park(self):
        from src.service.workflow_stage_service import WorkflowStage
        original = WorkflowStage.park
        run = await self.create_workflow({})

        async def early(stage, *args):
            job = await self.claim()
            self.assertTrue(await self.reply(job, [{"title": "A", "url": "https://a.example/1", "content": "A"}]))
            await original(stage, *args)

        with patch.object(WorkflowStage, "park", early):
            self.assertEqual((await self.step(run))["status"], "queued")
        self.assertEqual((await self.step(run))["status"], "success")
