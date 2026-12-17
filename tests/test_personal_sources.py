"""验证个人来源隔离、实际流水线及设备授权。"""
import asyncio
from unittest.mock import patch
from uuid import UUID, uuid4

from test_accounts import AccountDatabaseFixture
from src.service.run_service import get_run_execution
from src.service.workflow.pipeline import run_pipeline


class PersonalSourceTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.register()
        await self.register("bob")
        self.a = self.headers(await self.login())
        self.b = self.headers(await self.login("bob"))

    async def settings_for(self, headers):
        response = await self.client.get("/api/me/settings", headers=headers)
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    async def create(self, headers, source_id):
        return await self.client.post("/api/runs", headers=headers,
            json={"task_type": "workflow", "source_ids": [source_id]})

    async def pipeline(self, created):
        self.assertEqual(created.status_code, 202, created.text)
        uid = UUID(created.json()["run_id"])
        run = await get_run_execution(self.sessions, uid)
        await run_pipeline(session_factory=self.sessions, run_id=uid, prepared_snapshot=run["config_snapshot"])
        return await get_run_execution(self.sessions, uid)

    async def test_feed_validation_isolation_and_pull(self):
        settings = await self.settings_for(self.a)
        self.assertEqual(settings["effective"]["source_ids"], ["zhihu"])
        self.assertTrue({"weibo", "zhihu", "douyin"} <= {s["id"] for s in settings["sources"] if s["enabled"]})
        for url in ("http://127.0.0.1/", "http://[::1]/", "https://user:pw@example.org/", "https://example.org/?token=test"):
            response = await self.client.post("/api/me/feeds", headers=self.a, json={"name": "test", "url": url})
            self.assertEqual(response.status_code, 422)
        data = {"name": "个人", "url": "https://example.org/rss"}
        rss = b'<rss version="2.0"><channel><title>news</title><item><title>One</title><link>https://example.org/one</link></item></channel></rss>'
        with patch("src.service.personal_source_service.download_feed", return_value=(b"bad", data["url"], 1)):
            self.assertEqual((await self.client.post("/api/me/feeds", headers=self.a, json=data)).status_code, 422)
        with patch("src.service.personal_source_service.download_feed", return_value=(rss, data["url"], 1)):
            response = await self.client.post("/api/me/feeds", headers=self.a, json=data)
            self.assertEqual(response.status_code, 201, response.text)
            sid = response.json()["id"]
            self.assertEqual((await self.client.post("/api/me/feeds", headers=self.a, json=data)).status_code, 422)
        self.assertFalse((await self.settings_for(self.b))["feeds"])
        self.assertEqual((await self.create(self.b, sid)).status_code, 422)
        device = (await self.client.post("/api/me/devices", headers=self.a, json={"name": "电脑"})).json()
        auth = self.headers(device["token"])
        await self.client.post("/api/device/exchange", headers=auth, json={
            "capabilities": ["http_collect"], "login_status": {"http_collect": "public"}})
        self.assertEqual((await self.client.put("/api/me/devices/" + device["id"], headers=self.a,
                         json={"authorized": ["http_collect"]})).status_code, 204)
        with patch("src.news.public_feed.download_feed",
                   side_effect=AssertionError("个人 Feed 应由本机 Worker 采集")):
            task = asyncio.create_task(self.pipeline(await self.create(self.a, sid)))
            try:
                job = None
                for _ in range(60):
                    exchange = await self.client.post("/api/device/exchange", headers=auth, json={})
                    job = exchange.json()
                    if job:
                        break
                    await asyncio.sleep(0.05)
                self.assertEqual(job["capability"], "http_collect")
                await self.client.post("/api/device/exchange", headers=auth, json={
                    "job_id": job["job_id"], "claim": job["claim"], "ok": True,
                    "run_id": job["run_id"], "execution_version": job["execution_version"],
                    "items": [{"title": "One", "url": "https://example.org/one", "content": "One body"}],
                })
                run = await asyncio.wait_for(task, 8)
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            self.assertEqual(run["status"], "success", run)
        path = "/api/me/feeds/" + sid[9:]
        self.assertEqual((await self.client.delete(path, headers=self.b)).status_code, 404)
        self.assertEqual((await self.client.delete(path, headers=self.a)).status_code, 204)
        self.assertEqual((await self.create(self.a, sid)).status_code, 422)

    async def test_agent_discovery_is_independent_of_workflow_and_revocable(self):
        from types import SimpleNamespace
        from src.schemas import RunCreate
        from src.service.collection_service import SupplementaryCollection
        from src.service.workflow.pipeline import prepare_run
        from src.service.personal_source_service import directory
        from src.service.content_service import opencli_web_hosts
        settings = await self.settings_for(self.a)
        device = (await self.client.post("/api/me/devices", headers=self.a, json={"name": "本机"})).json()
        auth = self.headers(device["token"])
        path = "/api/me/devices/" + device["id"]
        keys = ["zhihu search", "weibo hot"]
        await self.client.post("/api/device/exchange", headers=auth, json={"capabilities": keys, "login_status": {k: "logged_in" for k in keys}})
        await self.client.put(path, headers=self.a, json={"authorized": keys})
        owner = UUID((await self.client.get("/api/me", headers=self.a)).json()["id"])
        personal = await directory(self.sessions, owner)
        snapshot = prepare_run(RunCreate(task_type="agent", question="事件调查"),
            settings["effective"], owner_id=owner, personal=personal)["analysis"]
        self.assertFalse(opencli_web_hosts(snapshot, owner))
        service = SupplementaryCollection(SimpleNamespace(owner_id=owner, sessions=self.sessions, snapshot=snapshot))
        def platforms(rows):
            return {item["operation"] for item in rows["items"] if item["channel"] == "opencli"}
        self.assertEqual(platforms(await service.live_catalog()), {"refresh", "search"})
        await self.client.post("/api/device/exchange", headers=auth, json={"capabilities": keys,
            "login_status": {"zhihu search": "not_logged_in", "weibo hot": "logged_in"}})
        self.assertEqual(platforms(await service.live_catalog()), {"refresh", "search"})
        await self.client.post("/api/device/exchange", headers=auth, json={"capabilities": keys,
            "login_status": {"zhihu search": "not_logged_in", "weibo hot": "logged_in"},
            "connection_errors": {"zhihu search": "login_required"}})
        self.assertEqual(platforms(await service.live_catalog()), {"refresh"})
        sid = "device-" + UUID(device["id"]).hex + "-zhihu.search"
        self.assertEqual((await self.client.put("/api/me/preferences", headers=self.a,
            json={"source_ids": [sid]})).status_code, 422)
        await self.client.put(path, headers=self.a, json={"authorized": []})
        self.assertEqual((await self.client.put(path, headers=self.a, json={"authorized": keys})).status_code, 422)
        self.assertEqual(platforms(await service.live_catalog()), set())
        self.assertEqual((await self.settings_for(self.a))["effective"], settings["effective"])

    async def test_device_authorization_claim_and_result(self):
        response = await self.client.post("/api/me/devices", headers=self.a, json={"name": "电脑"})
        device = response.json()
        auth = self.headers(device["token"])
        path = "/api/me/devices/" + device["id"]
        async def exchange(data):
            return await self.client.post("/api/device/exchange", headers=auth, json=data)
        self.assertEqual((await exchange({"capabilities": ["zhihu post"]})).status_code, 422)
        self.assertEqual((await exchange({"capabilities": ["zhihu hot"], "login_status": {"zhihu hot": "logged_in"}})).status_code, 200)
        grants = {"authorized": ["zhihu hot"]}
        sid = "device-" + UUID(device["id"]).hex + "-zhihu.hot"
        self.assertEqual((await self.create(self.a, sid)).status_code, 422)
        self.assertEqual((await self.client.put(path, headers=self.b, json=grants)).status_code, 422)
        self.assertEqual((await self.client.put(path, headers=self.a, json=grants)).status_code, 204)
        self.assertEqual((await self.create(self.b, sid)).status_code, 422)
        self.assertNotIn(sid, (await self.settings_for(self.a))["effective"]["source_ids"])
        task = asyncio.create_task(self.pipeline(await self.create(self.a, sid)))
        try:
            for _ in range(60):
                if task.done():
                    self.fail(str(await task))
                job = (await exchange({})).json()
                if job:
                    break
                await asyncio.sleep(.1)
            self.assertEqual(job["capability"], "zhihu hot")
            self.assertEqual((await exchange({})).json(), {})
            body = {"job_id": job["job_id"], "claim": job["claim"], "ok": True,
                    "items": [{"title": "事件", "url": "https://example.org/a", "content": "事件正文"}]}
            self.assertEqual((await exchange(dict(body, claim=str(uuid4())))).json(), {})
            self.assertTrue((await exchange(body)).json()["accepted"])
            self.assertEqual((await exchange(body)).json(), {})
            run = await asyncio.wait_for(task, 8)
            self.assertEqual(run["status"], "success", run)
            self.assertNotIn(device["token"], str(run))
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        from src.service.run_service import cancel_run
        created = await self.create(self.a, sid)
        uid = UUID(created.json()["run_id"])
        run = await get_run_execution(self.sessions, uid)
        from src.service.run_service import begin_run
        from src.service.device_service import local_execution, request_local
        from src.service.source_service import snapshot_crawl
        version, snapshot = await begin_run(self.sessions, uid, run["config_snapshot"])
        crawl = snapshot_crawl(snapshot["crawl"], run["owner_id"])
        with local_execution(self.sessions, uid, version, "workflow"):
            waiting = asyncio.create_task(request_local(crawl, crawl.platforms.sources[0]))
        try:
            for _ in range(40):
                job = (await exchange({})).json()
                if job:
                    break
                await asyncio.sleep(.1)
            await cancel_run(self.sessions, uid, owner_id=run["owner_id"])
            stale = dict(body, job_id=job["job_id"], claim=job["claim"])
            self.assertEqual((await exchange(stale)).json(), {})
        finally:
            waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)
        self.assertEqual((await self.client.put(path, headers=self.a, json={"authorized": []})).status_code, 204)
        self.assertEqual((await self.create(self.a, sid)).status_code, 422)
        self.assertEqual((await self.client.delete(path, headers=self.a)).status_code, 204)
        self.assertEqual((await exchange({})).status_code, 401)
