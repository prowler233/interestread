"""用户本机非 AI 采集、历史正文、流式筛选入库与 PostgreSQL 报告范围。"""
import asyncio
import json
import os
import unittest
from datetime import timedelta
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
from sqlalchemy import func, select, update

from config.crawl_settings import CrawlSettings, NewsNowSettings, PlatformSettings, RAJSettings, RAJSource
from src.db.database import now
from src.db.save_run_results import save_kept_batch
from src.db.tables import collection_observations, news_items, user_devices
from src.news.filter import FilterOutcome
from src.news.parse import NewsItem
from src.service.run_service import begin_run, get_run_record, submit_run
from src.worker import execute_run
from test_accounts import AccountDatabaseFixture


async def default_url_handler(url):
    return {"title": f"页面 {url}", "url": url, "source_excerpt": f"页面摘要 {url}",
            "content": f"页面正文 {url}"}


class LocalStreamingFixture(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.alice = await self.register("alice")
        self.owner = UUID(self.alice["id"])
        self.web_headers = self.headers(await self.login("alice"))
        device = (await self.client.post("/api/me/devices", headers=self.web_headers,
                                         json={"name": "我的电脑"})).json()
        self.device_id = device["id"]
        self.device_headers = self.headers(device["token"])
        await self.exchange({"capabilities": ["fetch_url", "http_collect"],
                             "login_status": {"fetch_url": "public", "http_collect": "public"}})
        response = await self.client.put(
            f"/api/me/devices/{self.device_id}", headers=self.web_headers,
            json={"authorized": ["fetch_url", "http_collect"]})
        self.assertEqual(response.status_code, 204, response.text)
        self.crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            platforms=PlatformSettings(enabled=False),
            RAJ=RAJSettings(feeds=[
                RAJSource(id="wire", name="Wire", url="https://wire.example/feed", limit=100),
                RAJSource(id="other", name="Other", url="https://other.example/feed", limit=100),
            ]),
            interval=0, timeout=10, local_collect_timeout=10, local_fetch_timeout=10,
            user_content_cache_ttl=120,
        )
        self.enterContext(patch("src.service.workflow.pipeline.CrawlSettings.load", return_value=self.crawl))
        self.fetch_url_calls = []
        self.http_jobs = []
        self.stop_device = asyncio.Event()
        self.device_tasks = set()

    async def asyncTearDown(self):
        self.stop_device.set()
        for task in list(self.device_tasks):
            task.cancel()
        await asyncio.gather(*self.device_tasks, return_exceptions=True)
        await super().asyncTearDown()

    async def exchange(self, body):
        return await self.client.post("/api/device/exchange", headers=self.device_headers, json=body)

    async def device_loop(self, http_handler, url_handler):
        """模拟本机 Worker：并发领取多个 HTTP 任务；URL 读取也可并行。"""
        async def handle(job):
            capability = job["capability"]
            payload = {"job_id": job["job_id"], "claim": job["claim"],
                       "run_id": job["run_id"], "execution_version": job["execution_version"]}
            try:
                if capability == "http_collect":
                    descriptor = json.loads(job["query"])
                    self.http_jobs.append(descriptor)
                    payload.update(ok=True, items=await http_handler(descriptor))
                elif capability == "fetch_url":
                    url = job.get("url") or job.get("query")
                    self.fetch_url_calls.append(url)
                    payload.update(ok=True, url=url, items=[await url_handler(url)])
                else:
                    payload.update(ok=False, items=[], error_type="Unsupported")
            except Exception as exc:
                payload.update(ok=False, items=[], error_type=type(exc).__name__)
            result = await self.exchange(payload)
            if result.status_code != 200:
                raise AssertionError(result.text)
        while not self.stop_device.is_set():
            try:
                response = await self.exchange({})
                job = response.json()
                if job:
                    task = asyncio.create_task(handle(job))
                    self.device_tasks.add(task)
                    task.add_done_callback(self.device_tasks.discard)
                else:
                    await asyncio.sleep(0.04)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(0.1)

    async def execute_with_device(self, run, http_handler, url_handler=default_url_handler):
        device = asyncio.create_task(self.device_loop(http_handler, url_handler))
        try:
            # 模拟投递器，只有回传唤醒后才启动下一次 worker 调用。
            async with asyncio.timeout(30):
                while True:
                    from src.db.tables import processing_runs
                    async with self.sessions() as session:
                        row = (await session.execute(select(processing_runs.c.status,
                            processing_runs.c.lease_expires_at).where(processing_runs.c.id == run))).mappings().one()
                    if row["status"] == "queued" or (
                            row["status"] == "running" and row["lease_expires_at"] <= now()):
                        await execute_run(run, session_factory=self.sessions)
                    elif row["status"] == "running":
                        await asyncio.sleep(0.04)
                    else:
                        return
        finally:
            device.cancel()
            await asyncio.gather(device, return_exceptions=True)
            pending = list(self.device_tasks)
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

    async def create_workflow(self, keyword, source_ids=("wire",)):
        response = await self.client.post(
            "/api/runs", headers=self.web_headers,
            json={"task_type": "workflow", "source_ids": list(source_ids), "keyword": keyword,
                  "max_items": 100},
        )
        self.assertEqual(response.status_code, 202, response.text)
        return UUID(response.json()["run_id"])

    async def wait_for(self, predicate, timeout=8):
        for _ in range(int(timeout / 0.05)):
            if await predicate():
                return
            await asyncio.sleep(0.05)
        raise AssertionError("等待流式数据库状态超时")


class LocalStreamingTests(LocalStreamingFixture):
    async def test_large_selection_and_device_state(self):
        ids = [f"feed-{i}" for i in range(251)]
        response = await self.client.put("/api/me/preferences", headers=self.web_headers,
                                         json={"source_ids": ids})
        self.assertEqual(response.status_code, 200, response.text)
        self.crawl.RAJ.feeds = [RAJSource(id=key, name=key, url=f"https://wire.example/{key}")
                                for key in ids]
        created = await self.client.post("/api/runs", headers=self.web_headers,
                                         json={"task_type": "workflow", "source_ids": ids, "max_items": 1})
        self.assertEqual(created.status_code, 202, created.text)
        await self.exchange({"bridge": "disconnected", "capabilities": ["fetch_url", "http_collect"],
                             "login_status": {"fetch_url": "public", "http_collect": "public"}})
        settings = (await self.client.get("/api/me/settings", headers=self.web_headers)).json()
        self.assertEqual(settings["effective"]["source_ids"], ids)
        self.assertEqual(settings["devices"][0]["bridge"], "disconnected")
        self.assertNotIn("_bridge", settings["devices"][0]["login_status"])

    async def test_streams_first_source_blocking_second_and_only_stores_kept_items(self):
        release_other = asyncio.Event()
        other_waiting = asyncio.Event()

        async def http_handler(descriptor):
            source = descriptor["source"]["id"]
            if source == "wire":
                return [
                    {"title": "KEEP wire", "url": "https://news.example/wire-keep?utm_source=x",
                     "content": "KEEP wire body"},
                    {"title": "drop wire", "url": "https://news.example/wire-drop",
                     "content": "drop raw body must not be stored"},
                ]
            other_waiting.set()
            await release_other.wait()
            return [{"title": "other KEEP", "url": "https://news.example/other-keep",
                     "content": "KEEP other body"}]

        run = await self.create_workflow({"include": ["KEEP"], "exclude": []},
                                         source_ids=("wire", "other"))
        task = asyncio.create_task(self.execute_with_device(run, http_handler))
        try:
            await asyncio.wait_for(other_waiting.wait(), 5)
            async def first_committed():
                async with self.sessions() as session:
                    rows = (await session.execute(select(collection_observations).where(
                        collection_observations.c.run_id == run))).mappings().all()
                    news = (await session.execute(select(news_items).where(
                        news_items.c.owner_id == self.owner))).mappings().all()
                return bool(rows) and bool(news)
            await self.wait_for(first_committed, timeout=6)
            self.assertFalse(task.done(), "另一来源未完成时首批入选资讯应已写入")
            async with self.sessions() as session:
                mid_obs = (await session.execute(select(collection_observations).where(
                    collection_observations.c.run_id == run))).mappings().all()
                mid_news = (await session.execute(select(news_items).where(
                    news_items.c.owner_id == self.owner))).mappings().all()
            self.assertEqual(len(mid_obs), 1)
            self.assertEqual(mid_obs[0]["source_id"], "wire")
            self.assertIn("wire-keep", mid_news[0]["normalized_url"])
            self.assertNotIn("drop wire", [row["title"] for row in mid_news])
            from src.service.run_service import workflow_progress
            from src.api.tasks import stream_workflow_progress
            from unittest.mock import AsyncMock, Mock
            request = Mock(is_disconnected=AsyncMock(return_value=False))
            request.app.state.sessions = self.sessions
            request.state.owner_id = self.owner
            response = await stream_workflow_progress(request)
            self.assertEqual(response.media_type, "text/event-stream")
            frame = await anext(response.body_iterator)
            await response.body_iterator.aclose()
            self.assertEqual(json.loads(frame.removeprefix("data: "))["active"][str(run)]["stored"], 1)
            self.assertNotIn(str(run), (await workflow_progress(self.sessions, None))["active"])
        finally:
            release_other.set()
            await task
        row = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(row["status"], "success", row.get("summary"))
        async with self.sessions() as session:
            observations = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run).order_by(
                collection_observations.c.position))).mappings().all()
            news = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().all()
        self.assertEqual(len(observations), 2)
        self.assertEqual({o["filter_status"] for o in observations}, {"kept"})
        self.assertEqual({n["title"] for n in news}, {"KEEP wire", "other KEEP"})
        self.assertTrue(all("content" not in n for n in news))
        summary = row["summary"]
        self.assertEqual(summary["filter"]["kept"], 2)
        self.assertEqual(summary["filter"]["excluded"], 1)
        self.assertEqual(len(summary["report_ids"]), 2)
        self.assertEqual({j["source"]["id"] for j in self.http_jobs}, {"wire", "other"})
        loaded = await self.client.get(f"/api/runs/{run}", headers=self.web_headers)
        self.assertEqual(loaded.status_code, 200, loaded.text)
        report = await self.client.get(f"/api/runs/{run}/report", headers=self.web_headers)
        self.assertEqual(report.status_code, 200, report.text)
        self.assertIn("KEEP wire", report.text)
        self.assertNotIn("drop wire", report.text)

    async def test_excluded_round_does_not_change_history(self):
        url = "https://news.example/keep-history"
        async def keep_http(descriptor):
            return [{"title": "历史 KEEP 标题", "source_excerpt": "历史 KEEP 摘要", "url": url, "content": "历史 KEEP 正文"}]
        run1 = await self.create_workflow({"include": ["KEEP"], "exclude": []})
        await self.execute_with_device(run1, keep_http)
        async with self.sessions() as session:
            before = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().one()
        run2 = await self.create_workflow({"include": ["不匹配词"], "exclude": []})
        await self.execute_with_device(
            run2, lambda descriptor: asyncio.sleep(0, result=[{"title": "新标题", "source_excerpt": "新标题摘要", "url": url, "content": ""}]),
            lambda url: asyncio.sleep(0, result={"title": "新标题", "url": url, "content": "不匹配"}))
        async with self.sessions() as session:
            after = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().one()
            run2_obs = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run2))).mappings().all()
        self.assertEqual(after["id"], before["id"])
        self.assertEqual(after["source_excerpt"], before["source_excerpt"])
        self.assertEqual(after["filter_status"], "kept")
        self.assertEqual(run2_obs, [])
        report = await self.client.get(f"/api/runs/{run2}/report", headers=self.web_headers)
        self.assertEqual(report.status_code, 200, report.text)
        self.assertNotIn("历史 KEEP 标题", report.text)
        self.assertEqual(self.fetch_url_calls, [])

    async def test_device_offline_fails_explicitly_without_server_collection_or_url_fallback(self):
        async with self.sessions.begin() as session:
            await session.execute(update(user_devices).where(user_devices.c.id == UUID(self.device_id)).values(
                seen_at=now() - timedelta(hours=1), checked_at=now() - timedelta(hours=1)))
        run = await self.create_workflow({"include": ["KEEP"], "exclude": []})
        with patch("src.news.public_feed.download_feed",
                   side_effect=AssertionError("user workflow must not fall back to server collection")), \
             patch("src.news.page_fetch.fetch_http_resource",
                   side_effect=AssertionError("server must not fetch HTTP sources")):
            await execute_run(run, session_factory=self.sessions)
        row = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(row["status"], "failed", row.get("summary"))
        failures = row["summary"].get("diagnostics", {}).get("failures", [])
        self.assertTrue(any("离线" in failure.get("reason", "") for failure in failures), failures)
        async with self.sessions() as session:
            self.assertEqual((await session.execute(select(func.count()).select_from(collection_observations).where(
                collection_observations.c.run_id == run))).scalar_one(), 0)
            self.assertEqual((await session.execute(select(func.count()).select_from(news_items).where(
                news_items.c.owner_id == self.owner))).scalar_one(), 0)


class KeptBatchWriterTests(AccountDatabaseFixture):
    async def test_kept_batch_is_idempotent_by_run_and_news_id_when_retry_order_changes(self):
        user = await self.register("alice")
        owner = UUID(user["id"])
        run = uuid4()
        snapshot = {"fixture": "kept-batch"}
        await submit_run(self.sessions, snapshot, run, owner_id=owner)
        version, _ = await begin_run(self.sessions, run, snapshot)
        stamp = now()
        a = NewsItem(channel="feed", source="wire", title="A", url="https://batch.example/a",
                     content="A body", observed_at=stamp)
        b = NewsItem(channel="feed", source="wire", title="B", url="https://batch.example/b",
                     content="B body", observed_at=stamp)
        out = FilterOutcome(index=0, status="kept", reason="相似度 0.9", tags=["主题 / 节"])
        async with self.sessions.begin() as session:
            await save_kept_batch(session, run, [(1, a, out), (2, b, out)], owner_id=owner)
        async with self.sessions() as session:
            first = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run).order_by(collection_observations.c.position))).mappings().all()
        # 重试时顺序颠倒，但 run_id + news_item_id 对应不变。
        async with self.sessions.begin() as session:
            await save_kept_batch(session, run, [(1, b, out), (2, a, out)], owner_id=owner)
        async with self.sessions() as session:
            second = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run).order_by(collection_observations.c.position))).mappings().all()
            news = (await session.execute(select(news_items).where(
                news_items.c.owner_id == owner))).mappings().all()
        self.assertEqual(len(second), 2)
        self.assertEqual({row["news_item_id"] for row in first}, {row["news_item_id"] for row in second})
        self.assertEqual({row["position"]: row["news_item_id"] for row in first},
                         {row["position"]: row["news_item_id"] for row in second})
        self.assertEqual(len(news), 2)
        self.assertEqual({row["filter_status"] for row in second}, {"kept"})
        self.assertNotIn("pending", {row["filter_status"] for row in news})


class LocalHttpCollectionUnitTests(unittest.IsolatedAsyncioTestCase):
    async def test_doctor_reads_only_connection_state(self):
        from src import local_worker
        for connected, expected in ((True, "connected"), (False, "disconnected")):
            data = {"daemonRunning": True, "extensionConnected": connected, "profiles": ["private"]}
            with patch.object(local_worker, "_run_opencli", return_value=json.dumps({"ok": True, "data": data})) as cli:
                self.assertEqual(await local_worker.bridge_status(None), expected)
                cli.assert_awaited_once_with(None, "doctor")
        with patch.object(local_worker, "_run_opencli", side_effect=TimeoutError):
            self.assertEqual(await local_worker.bridge_status(None), "error")


    async def test_newsnow_and_feed_run_on_worker_without_opencli_and_serialization_helpers(self):
        from config.crawl_settings import NewsNowSource
        from src import local_worker as worker
        from src.service.device_service import _http_collect_descriptor
        settings = CrawlSettings(_env_file=None, newsnow=NewsNowSettings(
            api_url="https://hot.example/api", sources=[NewsNowSource(id="hot", name="热榜")]),
            platforms=PlatformSettings(enabled=False), RAJ=RAJSettings(enabled=False))
        calls = []
        async def fake_http(url, **kwargs):
            calls.append((str(url), kwargs))
            if "hot.example" in str(url):
                return (json.dumps({"status": "success", "items": [{
                    "id": "h1", "title": "热榜一", "url": "https://news.example/hot1",
                    "content": "hot body"}]}).encode(), "https://hot.example/api?id=hot", "application/json")
            return (json.dumps({"version": "https://jsonfeed.org/version/1", "items": [{
                "id": "f1", "title": "Feed 一", "url": "https://news.example/feed1",
                "content_text": "feed body"}]}).encode(), str(url), "application/json")
        with patch.object(worker, "fetch_http_resource", side_effect=fake_http):
            newsnow_source = settings.newsnow.sources[0]
            descriptor = _http_collect_descriptor(settings, newsnow_source)
            items = await worker.collect_http_source(settings, json.loads(json.dumps(descriptor)))
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["title"], "热榜一")
            self.assertEqual(items[0]["url"], "https://news.example/hot1")
            feed = self.crawl_feed = RAJSource(id="wire", name="Wire", url="https://wire.example/feed")
            descriptor = _http_collect_descriptor(settings, feed)
            items = await worker.collect_http_source(settings, json.loads(json.dumps(descriptor)))
            self.assertEqual(items[0]["title"], "Feed 一")
            self.assertIn("feed body", items[0]["content"])
        self.assertEqual(len(calls), 2)
        self.assertEqual(await worker.login_states(None, ["fetch_url", "http_collect"]),
                         {"fetch_url": "public", "http_collect": "public"})
        with patch.object(worker, "collect_http_source", return_value=[{"title": "x"}]):
            self.assertEqual(await worker.execute(None, ["http_collect"], {
                "capability": "http_collect", "query": json.dumps({"kind": "feed"})}), [{"title": "x"}])


class StreamingRecoveryTests(LocalStreamingFixture):
    async def test_crash_after_committed_batch_then_resume_with_reordered_sources_keeps_idempotent_observations(self):
        release_other = asyncio.Event()
        other_waiting = asyncio.Event()
        order = ["wire", "other"]

        async def http_handler(descriptor):
            source = descriptor["source"]["id"]
            if source == "wire":
                return [{"title": "KEEP wire", "url": "https://news.example/crash-wire",
                         "content": "KEEP wire body"}]
            other_waiting.set()
            await release_other.wait()
            return [{"title": "other KEEP", "url": "https://news.example/crash-other",
                     "content": "KEEP other body"}]

        run = await self.create_workflow({"include": ["KEEP"], "exclude": []},
                                         source_ids=("wire", "other"))
        from src.news import filter as filter_module
        original_filter = filter_module.filter_items
        calls = 0

        async def flaky_filter(items, settings, **kwargs):
            nonlocal calls
            calls += 1
            if calls >= 2:
                raise RuntimeError("simulated worker crash during second filter")
            return await original_filter(items, settings, **kwargs)

        with patch.object(filter_module, "filter_items", side_effect=flaky_filter):
            task = asyncio.create_task(self.execute_with_device(run, http_handler))
            try:
                await asyncio.wait_for(other_waiting.wait(), 5)
                async def committed():
                    async with self.sessions() as session:
                        rows = (await session.execute(select(collection_observations).where(
                            collection_observations.c.run_id == run,
                            collection_observations.c.filter_status == "kept"))).mappings().all()
                    return bool(rows)
                await self.wait_for(committed, timeout=6)
                release_other.set()
                await task
            finally:
                release_other.set()
        row = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(row["status"], "failed")
        async with self.sessions() as session:
            before = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run).order_by(collection_observations.c.position))).mappings().all()
        self.assertEqual(len(before), 1)
        # 重试时让来源完成顺序相反，观察仍应更新同一条 run_id + news_item_id 记录。
        release2 = asyncio.Event(); wire_waiting = asyncio.Event()
        async def retry_http(descriptor):
            source = descriptor["source"]["id"]
            if source == "other":
                return [{"title": "other KEEP", "url": "https://news.example/crash-other",
                         "content": "KEEP other body"}]
            wire_waiting.set(); await release2.wait()
            return [{"title": "KEEP wire", "url": "https://news.example/crash-wire",
                     "content": "KEEP wire body"}]
        resumed = await self.client.post(f"/api/runs/{run}/resume", headers=self.web_headers)
        self.assertEqual(resumed.status_code, 202, resumed.text)
        task2 = asyncio.create_task(self.execute_with_device(run, retry_http))
        try:
            await asyncio.wait_for(wire_waiting.wait(), 5)
            await asyncio.sleep(0.1)
            release2.set()
            await task2
        finally:
            release2.set()
        row = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(row["status"], "success", row.get("summary"))
        async with self.sessions() as session:
            after = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run).order_by(collection_observations.c.position))).mappings().all()
            news = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().all()
        self.assertEqual(len(after), 2)
        self.assertEqual(len({row["news_item_id"] for row in after}), 2)
        self.assertTrue({row["news_item_id"] for row in before}.issubset(
            {row["news_item_id"] for row in after}))
        self.assertEqual(len(news), 2)
        self.assertEqual({row["filter_status"] for row in after}, {"kept"})


class PendingMigrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from sqlalchemy.ext.asyncio import create_async_engine
        from config.connect_settings import DatabaseSettings
        from sqlalchemy import text
        self.text = text
        self.schema = "test_pending_migration_" + uuid4().hex
        url = DatabaseSettings().sqlalchemy_url()
        self.admin = create_async_engine(url)
        async with self.admin.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{self.schema}"'))
        self.engine = create_async_engine(url, connect_args={"options": f"-csearch_path={self.schema}"})

    async def asyncTearDown(self):
        await self.engine.dispose()
        async with self.admin.begin() as connection:
            await connection.execute(self.text(f'DROP SCHEMA "{self.schema}" CASCADE'))
        await self.admin.dispose()

    async def test_pending_rows_are_backed_up_restored_or_removed_and_constraints_reject_pending(self):
        import json
        from alembic import command
        from alembic.config import Config
        from pathlib import Path

        def upgrade(connection):
            config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
            config.attributes["connection"] = connection
            command.upgrade(config, "20261215_24")
            owner = uuid4()
            run = uuid4()
            old_run = uuid4()
            valid_id = uuid4()
            overwritten_id = uuid4()
            pending_id = uuid4()
            event_id = uuid4()
            connection.execute(self.text(
                "INSERT INTO users(id,username,password_hash,created_at) VALUES(:id,'migrated','h',now())"),
                {"id": owner})
            for run_id, status in ((run, "running"), (old_run, "success")):
                connection.execute(self.text(
                    "INSERT INTO processing_runs(id,owner_id,status,execution_version,lease_expires_at,started_at,"
                    "finished_at,collected_at,config_snapshot,summary,source_results,source_failures) "
                    "VALUES(:id,:o,:status,1,now(),now(),now(),now(),'{}'::jsonb,'{}'::jsonb,'[]','[]')"),
                    {"id": run_id, "o": owner, "status": status})

            def add_news(item_id, title, url, status, content):
                connection.execute(self.text(
                    "INSERT INTO news_items(id,owner_id,normalized_url,title,url,channel,source_id,source_excerpt,"
                    "content,version_summary,filter_status,filter_reason,tags,last_run_id,first_seen_at,last_seen_at) "
                    "VALUES(:id,:o,:url,:title,:url,'feed','wire','',:content,'',:status,'old reason','[]'::jsonb,:run,now(),now())"),
                    {"id": item_id, "o": owner, "title": title, "url": url, "content": content,
                     "status": status, "run": run})
            add_news(valid_id, "Valid", "https://example.org/valid", "kept", "valid body")
            add_news(overwritten_id, "Overwritten", "https://example.org/overwritten", "pending", "pending body")
            add_news(pending_id, "Pending only", "https://example.org/pending", "pending", "pending only body")
            for position, item_id, status in ((1, valid_id, "kept"), (2, overwritten_id, "pending"),
                                                (3, pending_id, "pending")):
                connection.execute(self.text(
                    "INSERT INTO collection_observations(run_id,position,news_item_id,channel,source_id,"
                    "filter_status,filter_reason,tags) VALUES(:r,:p,:n,'feed','wire',:st,'r','[]'::jsonb)"),
                    {"r": run, "p": position, "n": item_id, "st": status})
            connection.execute(self.text(
                "INSERT INTO collection_observations(run_id,position,news_item_id,channel,source_id,"
                "filter_status,filter_reason,tags) VALUES(:r,1,:n,'feed','wire','kept','historical ok','[]'::jsonb)"),
                {"r": old_run, "n": overwritten_id})
            connection.execute(self.text(
                "INSERT INTO events(id,owner_id,seed_news_id,title,settings,created_at,updated_at) "
                "VALUES(:id,:o,:seed,'ev','{}'::jsonb,now(),now())"),
                {"id": event_id, "o": owner, "seed": valid_id})
            command.upgrade(config, "head")

        async with self.engine.begin() as connection:
            await connection.run_sync(upgrade)
            backups = (await connection.execute(self.text(
                "SELECT count(*) FROM migration_25_news_items_pending_backup"))).scalar_one()
            obs_backups = (await connection.execute(self.text(
                "SELECT count(*) FROM migration_25_collection_observations_pending_backup"))).scalar_one()
            self.assertEqual(backups, 2)
            self.assertEqual(obs_backups, 2)
            statuses = dict((await connection.execute(self.text(
                "SELECT title, filter_status FROM news_items"))).all())
            self.assertEqual(statuses.get("Valid"), "kept")
            self.assertEqual(statuses.get("Overwritten"), "kept")
            self.assertNotIn("Pending only", statuses)
            self.assertEqual((await connection.execute(self.text(
                "SELECT count(*) FROM collection_observations WHERE filter_status='pending'"))).scalar_one(), 0)
            self.assertEqual((await connection.execute(self.text(
                "SELECT count(*) FROM collection_observations WHERE run_id IS NOT NULL"))).scalar_one(), 2)
            self.assertEqual((await connection.execute(self.text(
                "SELECT count(*) FROM events"))).scalar_one(), 1)
            # 新约束不再接受 pending 状态。
            from sqlalchemy.exc import IntegrityError
            with self.assertRaises(IntegrityError):
                async with connection.begin_nested():
                    await connection.execute(self.text(
                        "UPDATE news_items SET filter_status='pending' WHERE title='Valid'"))
            with self.assertRaises(IntegrityError):
                async with connection.begin_nested():
                    await connection.execute(self.text(
                        "UPDATE collection_observations SET filter_status='pending'"))


class MetadataEnrichmentTests(LocalStreamingFixture):
    async def test_only_missing_title_or_summary_fetches_url_metadata(self):
        from unittest.mock import patch
        from semantic_stubs import KeywordSemanticReranker

        run = await self.create_workflow({"include": ["KEEP"], "exclude": []}, source_ids=("wire",))

        async def http_handler(descriptor):
            return [
                {"title": "KEEP 完整资讯", "source_excerpt": "已有摘要",
                 "url": "https://news.example/complete", "content": "正文"},
                {"title": "KEEP 缺摘要", "source_excerpt": "",
                 "url": "https://news.example/no-summary", "content": ""},
                {"title": "", "source_excerpt": "",
                 "url": "https://news.example/no-title", "content": ""},
            ]

        async def url_handler(url):
            return {"title": "KEEP 补全标题", "url": url,
                    "source_excerpt": "补全摘要", "content": "补全正文"}

        with patch("src.service.workflow.pipeline.HybridReranker.create",
                   side_effect=KeywordSemanticReranker):
            await self.execute_with_device(run, http_handler, url_handler)
        self.assertCountEqual(self.fetch_url_calls,
                              ["https://news.example/no-summary", "https://news.example/no-title"])
        async with self.sessions() as session:
            rows = {row["normalized_url"]: row for row in (await session.execute(
                select(news_items).where(news_items.c.owner_id == self.owner))).mappings().all()}
        self.assertEqual(rows["https://news.example/complete"]["title"], "KEEP 完整资讯")
        self.assertEqual(rows["https://news.example/complete"]["source_excerpt"], "已有摘要")
        self.assertEqual(rows["https://news.example/no-summary"]["title"], "KEEP 缺摘要")
        self.assertEqual(rows["https://news.example/no-summary"]["source_excerpt"], "补全摘要")
        self.assertEqual(rows["https://news.example/no-title"]["title"], "KEEP 补全标题")
        self.assertEqual(rows["https://news.example/no-title"]["source_excerpt"], "补全摘要")
