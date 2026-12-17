"""混合向量检索与本机 URL 正文读取测试。"""
import asyncio
import os
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
from pydantic import ValidationError
from sqlalchemy import func, select, update

from config.crawl_settings import CrawlSettings, NewsNowSettings, PlatformSettings, RAJSettings
from config.crawl_settings import RAJSource
from src.db.database import now
from src.db.tables import device_jobs, user_devices
from src.news.page_fetch import (
    extract_page, fetch_url_page, resolve_public_url, validate_public_url,
)
from src.news import content_cache
from src.service.device_service import (
    LocalFetchFailed, LocalFetchUnavailable, local_execution, request_local_url,
)
from src.service.run_service import begin_run, submit_run
from test_accounts import AccountDatabaseFixture


ROOT = __import__("pathlib").Path(__file__).resolve().parents[1]


def cleanup_keys(namespace):
    from config.api_settings import QueueSettings
    from redis import Redis
    client = Redis.from_url(QueueSettings().redis_url.get_secret_value())
    keys = list(client.scan_iter(f"{namespace}:*"))
    if keys:
        client.delete(*keys)
    client.close()


class LocalContentUnitTests(unittest.IsolatedAsyncioTestCase):
    def test_public_url_validation_rules(self):
        for url in ("ftp://example.org/a", "http://localhost/a", "http://127.0.0.1/a",
                    "http://[::1]/a", "http://user:pass@example.org/a", "http://10.0.0.1/a",
                    "http://192.168.1.1/a", "http://169.254.169.254/latest", "not-a-url"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                validate_public_url(url)
        self.assertEqual(validate_public_url("https://example.org/a"), httpx.URL("https://example.org/a"))

    async def test_dns_resolution_rejects_private_address(self):
        from unittest.mock import AsyncMock, MagicMock
        loop = MagicMock()
        loop.getaddrinfo = AsyncMock(return_value=[(2, 1, 6, b"", ("10.0.0.8", 80))])
        with patch("asyncio.get_running_loop", return_value=loop):
            with self.assertRaisesRegex(Exception, "私有"):
                await resolve_public_url(httpx.URL("http://example.org/a"))

    async def test_page_fetch_redirects_revalidate_limits_and_extract_metadata(self):
        requested_targets = []
        responses = [
            httpx.Response(302, headers={"location": "https://example.org/final?utm_source=x"}),
            httpx.Response(200, headers={"content-type": "text/html; charset=utf-8"}, html=(
                "<html><head><title>测试标题</title>"
                "<meta name='author' content='Alice'>"
                "<meta property='article:published_time' content='2026-01-02T03:04:05Z'>"
                "</head><body><article>中文正文 Battery recall</article></body></html>")),
        ]

        async def resolve(target):
            requested_targets.append(str(target))
            from ipaddress import ip_address
            return ip_address("93.184.216.34"), target
        requests = []

        def handler(request):
            requests.append(request)
            self.assertEqual(request.headers["host"], "example.org")
            return responses[min(len(requests) - 1, len(responses) - 1)]

        with patch("src.news.page_fetch.resolve_public_url", resolve):
            page = await fetch_url_page(
                "https://EXAMPLE.org/start?utm_source=x#frag", max_redirects=3,
                transport=httpx.MockTransport(handler),
            )
        self.assertEqual(page["title"], "测试标题")
        self.assertEqual(page["url"], "https://example.org/start")
        self.assertIn("中文正文 Battery recall", page["content"])
        self.assertEqual(page["author"], "Alice")
        self.assertEqual(page["published_at"], "2026-01-02T03:04:05Z")
        self.assertEqual(len(requests), 2)
        self.assertEqual(requested_targets, ["https://example.org/start", "https://example.org/final"])

        # 每次重定向重新拒绝私有地址，且只发出第一个请求。
        calls = []
        async def resolve_any(target):
            from ipaddress import ip_address
            return ip_address("93.184.216.34"), target
        def redirect_private(request):
            calls.append(str(request.url))
            return httpx.Response(302, headers={"location": "http://127.0.0.1/secret"})
        with patch("src.news.page_fetch.resolve_public_url", resolve_any):
            with self.assertRaises(ValueError):
                await fetch_url_page("https://example.org/start", max_redirects=3,
                                     transport=httpx.MockTransport(redirect_private))
        self.assertEqual(len(calls), 1)

        # 内容类型与大小限制
        async def resolve_any(target):
            from ipaddress import ip_address
            return ip_address("93.184.216.34"), target
        with patch("src.news.page_fetch.resolve_public_url", resolve_any):
            with self.assertRaises(Exception):
                await fetch_url_page("https://example.org/file", transport=httpx.MockTransport(
                    lambda request: httpx.Response(200, headers={"content-type": "application/pdf"}, content=b"%PDF")))
            with self.assertRaises(Exception):
                await fetch_url_page("https://example.org/large", max_bytes=20,
                    transport=httpx.MockTransport(lambda request: httpx.Response(
                        200, headers={"content-type": "text/plain"}, content=b"x" * 100)))

    async def test_local_worker_fetch_url_capability_and_execute(self):
        from src import local_worker as worker
        self.assertEqual(await worker.login_states(None, ["fetch_url"]), {"fetch_url": "public"})
        page = {"title": "本地标题", "url": "https://example.org/a", "content": "本机读取的正文" * 3000,
                "author": "Bob", "source_excerpt": "摘要", "published_at": "2026-01-01"}
        with patch.object(worker, "fetch_url_page", return_value=page) as fetch:
            items = await worker.execute(None, ["fetch_url"], {
                "capability": "fetch_url", "url": "https://example.org/a?utm_source=x"})
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["title"], "本地标题")
        self.assertEqual(items[0]["content"], page["content"])
        self.assertEqual(items[0]["url"], "https://example.org/a")
        with self.assertRaises(ValueError):
            await worker.execute(None, ["a search"], {"capability": "fetch_url", "url": "https://example.org/a"})

    async def test_user_content_cache_key_owner_scoped_and_ttl_expires(self):
        namespace = "test_ttl_" + uuid4().hex
        owner, other = uuid4(), uuid4()
        with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}):
            cache = content_cache.UserContentCache()
            try:
                await cache.set(owner, "https://example.org/a", {"content": "正文"}, 1)
                self.assertEqual((await cache.get(owner, "https://example.org/a"))["content"], "正文")
                self.assertIsNone(await cache.get(other, "https://example.org/a"))
                self.assertIn(str(owner), cache.key(owner, "https://example.org/a"))
                await asyncio.sleep(1.15)
                self.assertIsNone(await cache.get(owner, "https://example.org/a"))
            finally:
                await cache.close()
                cleanup_keys(namespace)


class LocalWorkerFetchPostgresTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        user = await self.register("alice")
        self.owner = UUID(user["id"])
        self.web_headers = self.headers(await self.login("alice"))
        device = (await self.client.post("/api/me/devices", headers=self.web_headers, json={"name": "电脑"})).json()
        self.device_id = device["id"]
        self.auth = self.headers(device["token"])
        await self.exchange({"capabilities": ["fetch_url"], "login_status": {"fetch_url": "public"}})
        response = await self.client.put(f"/api/me/devices/{self.device_id}", headers=self.web_headers,
                                         json={"authorized": ["fetch_url"]})
        self.assertEqual(response.status_code, 204, response.text)
        self.crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            platforms=PlatformSettings(enabled=False), RAJ=RAJSettings(enabled=False),
            interval=0, local_fetch_timeout=4, local_fetch_fallback=True, user_content_cache_ttl=60,
        )

    async def exchange(self, body):
        return await self.client.post("/api/device/exchange", headers=self.auth, json=body)

    async def make_run(self):
        run = uuid4()
        await submit_run(self.sessions, {"fixture": "local-url"}, run, owner_id=self.owner)
        version, _ = await begin_run(self.sessions, run, {"fixture": "local-url"})
        return run, version

    async def test_job_claim_result_validation_idempotency_and_stale_lease(self):
        run, version = await self.make_run()
        url = "https://news.example/a?utm_source=x#frag"
        item_payload = {"title": "设备读取标题", "url": "https://news.example/a?utm_source=x",
                        "content": "设备读取正文", "author": "Alice", "source_excerpt": "摘要",
                        "published_at": "2026-01-02"}
        with local_execution(self.sessions, run, version, "workflow"):
            task = asyncio.create_task(request_local_url(self.crawl, url))
            job = None
            for _ in range(60):
                job = (await self.exchange({})).json()
                if job:
                    break
                await asyncio.sleep(0.05)
            self.assertIsNotNone(job)
            self.assertEqual(job["capability"], "fetch_url")
            self.assertEqual(job["url"], "https://news.example/a")
            self.assertEqual(job["run_id"], str(run))
            self.assertEqual(job["execution_version"], version)
            base = {"job_id": job["job_id"], "claim": job["claim"], "ok": True,
                    "run_id": job["run_id"], "execution_version": version,
                    "url": "https://news.example/a", "items": [item_payload]}
            self.assertEqual((await self.exchange({**base, "run_id": str(uuid4())})).json(), {})
            self.assertEqual((await self.exchange({**base, "items": [
                {**item_payload, "url": "https://news.example/other"}]})).json(), {})
            self.assertEqual((await self.exchange({**base, "execution_version": version + 1})).json(), {})
            accepted = await self.exchange(base)
            self.assertTrue(accepted.json()["accepted"])
            result = await asyncio.wait_for(task, 5)
            self.assertEqual(result["title"], "设备读取标题")
            self.assertEqual(result["content"], "设备读取正文")
            # 重复读取同一 run/URL 复用已完成任务，不新建 job。
            again = await request_local_url(self.crawl, url)
            self.assertEqual(again["content"], result["content"])
            async with self.sessions() as session:
                jobs = (await session.execute(select(func.count()).select_from(device_jobs).where(
                    device_jobs.c.run_id == run))).scalar_one()
            self.assertEqual(jobs, 1)
            self.assertEqual((await self.exchange(base)).json(), {})
        # 过期 execution_version 的设备结果不能提交。
        run2, version2 = await self.make_run()
        with local_execution(self.sessions, run2, version2, "workflow"):
            task2 = asyncio.create_task(request_local_url(self.crawl, "https://news.example/b"))
            job2 = None
            for _ in range(60):
                job2 = (await self.exchange({})).json()
                if job2:
                    break
                await asyncio.sleep(0.05)
            async with self.sessions.begin() as session:
                await session.execute(update(__import__("src.db.tables", fromlist=["processing_runs"]).processing_runs)
                                      .where(__import__("src.db.tables", fromlist=["processing_runs"]).processing_runs.c.id == run2)
                                      .values(execution_version=version2 + 1))
            stale = {"job_id": job2["job_id"], "claim": job2["claim"], "ok": True,
                     "run_id": str(run2), "execution_version": version2,
                     "url": "https://news.example/b", "items": [{**item_payload, "url": "https://news.example/b"}]}
            self.assertEqual((await self.exchange(stale)).json(), {})
            with self.assertRaises(Exception):
                await asyncio.wait_for(task2, 5)

    async def test_offline_unauthorized_and_revoked_device_failures(self):
        run, version = await self.make_run()
        url = "https://news.example/offline"
        async with self.sessions.begin() as session:
            await session.execute(update(user_devices).where(
                user_devices.c.id == UUID(self.device_id)).values(seen_at=now() - __import__("datetime").timedelta(minutes=10)))
        with local_execution(self.sessions, run, version, "workflow"):
            with self.assertRaises(LocalFetchUnavailable):
                await request_local_url(self.crawl, url)
        # 重新同步上线并撤销 fetch_url 后不能派发新任务。
        await self.exchange({"capabilities": ["fetch_url"], "login_status": {"fetch_url": "public"}})
        run2, version2 = await self.make_run()
        with local_execution(self.sessions, run2, version2, "workflow"):
            task = asyncio.create_task(request_local_url(self.crawl, url))
            job = None
            for _ in range(60):
                job = (await self.exchange({})).json()
                if job:
                    break
                await asyncio.sleep(0.05)
            await self.client.put(f"/api/me/devices/{self.device_id}", headers=self.web_headers,
                                  json={"authorized": []})
            with self.assertRaises(LocalFetchFailed):
                await asyncio.wait_for(task, 5)
            self.assertEqual((await self.exchange({})).json(), {})

if __name__ == "__main__":
    unittest.main()
