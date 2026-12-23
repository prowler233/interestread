"""分阶段执行只用隔离数据库与模拟设备，不依赖常驻 Celery。"""
import asyncio
from datetime import timedelta
from unittest.mock import patch

from sqlalchemy import select, update

from src.tasks.settings import QueueSettings
from src.db.database import ExecutionLost, guard, now
from src.db.tables import task_outbox, device_jobs, processing_runs
from src.tasks.runs import cancel_run, get_run_record, reconcile_runs, workflow_progress
from src.tasks.worker import execute_run, dispatch_one
from tests.workflow.test_local_collection_streaming import LocalStreamingFixture


class WorkflowStages(LocalStreamingFixture):
    async def step(self, run):
        await asyncio.wait_for(execute_run(run, session_factory=self.sessions), 4)
        return await get_run_record(self.sessions, run, owner_id=self.owner)

    async def claim(self):
        job = (await self.exchange({})).json()
        self.assertIn("claim", job)
        return job

    async def reply(self, job, items):
        items = [{"source_excerpt": "测试摘要", **item} for item in items]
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
        self.assertEqual((await self.exchange({})).json(), {})
        p = (await workflow_progress(self.sessions, self.owner))["active"][str(run)]
        self.assertEqual((p["filtered"], p["stored"]), (2, 2))
        self.assertTrue((await self.reply(b, []))["accepted"])
        final = await self.step(run)
        self.assertEqual(final["status"], "success")
        self.assertEqual(final["summary"]["filter"]["kept"], 2)
        self.assertEqual(final["summary"]["sources"], 2)
        async with self.sessions() as session:
            self.assertIsNone(await session.scalar(select(task_outbox.c.workflow).where(task_outbox.c.run_id == run)))

    async def test_pause_api_keeps_saved_sources_and_fences_old_device_work(self):
        run = await self.create_workflow({}, ("wire", "other"))
        await self.step(run)
        first, pending = await self.claim(), await self.claim()
        self.assertTrue((await self.reply(first, [
            {"title": "气象预报", "url": "https://news.example/weather"}]))["accepted"])
        before = await self.step(run)
        self.assertEqual(before["summary"]["progress"]["phase"], "waiting_device")

        path = f"/api/runs/{run}"
        for _ in range(2):
            response = await self.client.post(path + "/pause", headers=self.web_headers)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json()["status"], "paused")
            paused = await get_run_record(self.sessions, run, owner_id=self.owner)
            self.assertEqual(paused["execution_version"], before["execution_version"] + 1)
        self.assertEqual((await self.client.get(path + "/result", headers=self.web_headers)).status_code, 409)
        progress = (await workflow_progress(self.sessions, self.owner))["active"][str(run)]
        self.assertEqual((progress["stored"], progress["phase"]), (1, "paused"))
        self.assertFalse(await dispatch_one(self.sessions, lambda _: self.fail("暂停任务不能投递")))
        self.assertEqual((await self.step(run))["status"], "paused")
        self.assertFalse(await self.reply(pending, []))

        response = await self.client.post(path + "/resume", headers=self.web_headers)
        self.assertEqual(response.status_code, 202, response.text)
        await self.step(run)
        new_job = await self.claim()
        self.assertEqual(new_job["query"], pending["query"])
        self.assertEqual(new_job["job_id"], pending["job_id"])
        self.assertNotEqual(new_job["claim"], pending["claim"])
        self.assertTrue((await self.reply(new_job, [
            {"title": "芯片发布", "url": "https://news.example/chip"}]))["accepted"])
        result = await self.step(run)
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["summary"]["stored_unique_identities"], 2)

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

    async def test_concurrent_source_callbacks_wake_workflow_once(self):
        run = await self.create_workflow({}, ("wire", "other"))
        await self.step(run)
        a, b = await self.claim(), await self.claim()
        receipts = await asyncio.gather(
            self.reply(a, [{"title": "气象预报", "url": "https://news.example/weather"}]),
            self.reply(b, [{"title": "芯片发布", "url": "https://news.example/chip"}]),
        )
        self.assertTrue(all(reply.get("accepted") for reply in receipts))
        published = []

        async def send(uid):
            published.append(uid)

        self.assertTrue(await dispatch_one(self.sessions, send))
        self.assertFalse(await dispatch_one(self.sessions, send))
        self.assertEqual(published, [run])
        row = await self.step(run)
        self.assertEqual(row["status"], "success")
        self.assertEqual(row["summary"]["stored_unique_identities"], 2)

    async def test_platform_queries_are_not_repeated(self):
        self.crawl.platforms.enabled = True
        await self.exchange({"capabilities": ["bilibili search"], "login_status": {"bilibili search": "logged_in"}})
        granted = await self.client.put("/api/me/devices/" + self.device_id, headers=self.web_headers,
                                        json={"authorized": ["bilibili search"]})
        self.assertEqual(granted.status_code, 204)
        source = "device-" + self.device_id.replace("-", "") + "-bilibili.search"
        with patch("src.workflow.filter.split_terms", return_value=["A", "B"]):
            run = await self.create_workflow({"include": ["KEEP"]}, (source,))
            await self.step(run)
            for query in ("A", "B"):
                job = await self.claim()
                self.assertEqual(job["query"], query)
                title = {"A": "KEEP 航天运载器发射", "B": "KEEP 当代艺术展览开幕"}[query]
                await self.reply(job, [{"title": title, "url": "https://example.org/" + query}])
                row = await self.step(run)
        self.assertEqual(row["status"], "success")
        self.assertEqual(row["summary"]["stored_unique_identities"], 2)
        self.assertEqual(row["source_results"][0]["valid_count"], 2)

    async def test_duplicate_across_search_handoffs_never_reenters_filter_queue(self):
        self.crawl.platforms.enabled = True
        await self.exchange({"capabilities": ["bilibili search"], "login_status": {"bilibili search": "logged_in"}})
        granted = await self.client.put("/api/me/devices/" + self.device_id, headers=self.web_headers,
                                        json={"authorized": ["bilibili search"]})
        self.assertEqual(granted.status_code, 204)
        source = "device-" + self.device_id.replace("-", "") + "-bilibili.search"
        with patch("src.workflow.filter.split_terms", return_value=["A", "B"]):
            run = await self.create_workflow({"include": ["KEEP"]}, (source,))
            await self.step(run)
            for query in ("A", "B"):
                job = await self.claim()
                self.assertEqual(job["query"], query)
                await self.reply(job, [{"title": "KEEP 资讯", "url": "https://example.org/post?utm_source=" + query}])
                row = await self.step(run)
        self.assertEqual(row["status"], "success")
        self.assertEqual(row["summary"]["queued_candidates"], 1)
        self.assertEqual(row["summary"]["duplicate_urls_before_queue"], 1)
        self.assertEqual(row["summary"]["stored_unique_identities"], 1)

    async def test_opencli_login_failure_is_reported_once_and_stops_remaining_queries(self):
        self.crawl.platforms.enabled = True
        await self.exchange({"capabilities": ["bilibili search"], "login_status": {"bilibili search": "logged_in"}})
        response = await self.client.put("/api/me/devices/" + self.device_id, headers=self.web_headers,
                                         json={"authorized": ["bilibili search"]})
        self.assertEqual(response.status_code, 204)
        source = "device-" + self.device_id.replace("-", "") + "-bilibili.search"
        with patch("src.workflow.filter.split_terms", return_value=["A", "B"]):
            run = await self.create_workflow({"include": ["KEEP"]}, (source,))
            await self.step(run)
            job = await self.claim()
            payload = {key: job[key] for key in ("job_id", "claim", "run_id", "execution_version")}
            await self.exchange({"capabilities": ["bilibili search"],
                                 "login_status": {"bilibili search": "not_logged_in"},
                                 "connection_errors": {"bilibili search": "login_required"}})
            response = await self.exchange(dict(payload, ok=False, error_type="OpenCliAuthError"))
            self.assertTrue(response.json().get("accepted"))
            row = await self.step(run)
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["summary"]["errors_by_stage"], {"fetch": 1})
        self.assertTrue(row["summary"]["diagnostics"]["failures"][0]["trace_id"])
        self.assertEqual((await self.exchange({})).json(), {})

    async def test_connection_recovery_failure_stops_remaining_queries_for_this_run(self):
        self.crawl.platforms.enabled = True
        await self.exchange({"capabilities": ["bilibili search"],
                             "login_status": {"bilibili search": "logged_in"}, "bridge": "connected"})
        response = await self.client.put("/api/me/devices/" + self.device_id, headers=self.web_headers,
                                         json={"authorized": ["bilibili search"]})
        self.assertEqual(response.status_code, 204)
        source = "device-" + self.device_id.replace("-", "") + "-bilibili.search"
        with patch("src.workflow.filter.split_terms", return_value=["A", "B"]):
            run = await self.create_workflow({"include": ["KEEP"]}, (source,))
            await self.step(run)
            job = await self.claim()
            payload = {key: job[key] for key in ("job_id", "claim", "run_id", "execution_version")}
            response = await self.exchange(dict(payload, ok=False, error_type="OpenCliConnectionUnavailable"))
            self.assertTrue(response.json().get("accepted"))
            row = await self.step(run)
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["summary"]["errors_by_stage"], {"fetch": 1})
        self.assertTrue(row["summary"]["diagnostics"]["failures"][0]["trace_id"])
        self.assertEqual((await self.exchange({})).json(), {})

    async def test_saturated_section_skips_its_remaining_query(self):
        from uuid import UUID, uuid4

        self.crawl.platforms.enabled = True
        await self.exchange({"capabilities": ["bilibili search"], "login_status": {"bilibili search": "logged_in"}})
        response = await self.client.put("/api/me/devices/" + self.device_id, headers=self.web_headers,
                                         json={"authorized": ["bilibili search"]})
        self.assertEqual(response.status_code, 204)
        source = "device-" + self.device_id.replace("-", "") + "-bilibili.search"
        sections = [
            {"id": str(uuid4()), "title": "热门", "keywords": ["KEEP", "NOTICE"]},
            {"id": str(uuid4()), "title": "新作", "keywords": ["RELEASE"]},
        ]
        with patch("src.workflow.filter.split_terms", side_effect=lambda groups, *_: groups[0]):
            response = await self.client.post("/api/runs", headers=self.web_headers, json={
                "source_ids": [source], "task_type": "workflow", "max_items": 2,
                "keyword": {"topics": [{"id": str(uuid4()), "title": "游戏", "sections": sections}]},
            })
            self.assertEqual(response.status_code, 202, response.text)
            run = UUID(response.json()["run_id"])
            await self.step(run)
            for query, title in (("KEEP", "KEEP 玩家评价"), ("RELEASE", "RELEASE 新作正式发布")):
                job = await self.claim()
                self.assertEqual(job["query"], query)
                await self.reply(job, [{"title": title, "url": f"https://example.org/{query}"}])
                row = await self.step(run)
        self.assertEqual(row["status"], "success")
        self.assertEqual(row["summary"]["stored_unique_identities"], 2)

    async def test_crash_after_device_dispatch_before_first_handoff(self):
        from src.tasks.runs import begin_run
        from src.workflow.stage import WorkflowStage, current_stage, DevicePending
        from src.devices.service import local_execution, request_local_http_collect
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
        from src.workflow.stage import WorkflowStage
        original = WorkflowStage.park
        run = await self.create_workflow({})

        async def early(stage, *args):
            job = await self.claim()
            self.assertTrue(await self.reply(job, [{"title": "A", "url": "https://a.example/1", "content": "A"}]))
            await original(stage, *args)

        with patch.object(WorkflowStage, "park", early):
            self.assertEqual((await self.step(run))["status"], "queued")
        self.assertEqual((await self.step(run))["status"], "success")
