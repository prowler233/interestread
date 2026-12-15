"""混合向量检索与本机 URL 正文读取测试。"""
import asyncio
import json
import os
import re
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
from pydantic import ValidationError
from sqlalchemy import delete, func, select, update

from config.crawl_settings import CrawlSettings, NewsNowSettings, PlatformSettings, RAJSettings
from config.crawl_settings import RAJSource
from src.db.database import now
from src.db.tables import collection_observations, device_jobs, news_items, user_devices
from src.db.save_run_results import save_collected_news
from src.news.enrich import item_identity
from src.news.filter import FilterOutcome
from src.news.page_fetch import (
    extract_page, fetch_url_page, resolve_public_url, validate_public_url,
)
from src.news.parse import NewsItem
from src.news import semantic
from src.news.semantic import fuse_scores, rank, sparse_cosine, workflow_bodies
from src.schemas import DeviceExchange
from src.service import device_service  # noqa: F401
from src.service.device_service import (
    LocalFetchFailed, LocalFetchUnavailable, local_execution, request_local_url,
)
from src.service.run_service import begin_run, submit_run
from src.worker import execute_run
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


class HybridSemanticUnitTests(unittest.IsolatedAsyncioTestCase):
    @unittest.skipUnless((ROOT / ".state/bge-m3/model_quantized.onnx").is_file(), "BGE-M3 模型未安装")
    async def test_real_bge_m3_bilingual_and_cross_lingual_hybrid_scores(self):
        from config.semantic_settings import SemanticSettings
        from src.news import semantic as real_semantic
        dense = real_semantic.encode_dense([
            "电池召回", "Battery recall announced", "电池召回正式发布",
            "今天天气很好，适合去公园散步。", "Battery recall announced by the company",
        ])
        sparse = real_semantic.encode_sparse([
            "电池召回", "Battery recall announced", "电池召回正式发布",
            "今天天气很好，适合去公园散步。", "Battery recall announced by the company",
        ])
        import numpy as np
        def pair(q, d):
            dense_score = max(0.0, float(np.dot(dense[q], dense[d])))
            normalized = (dense_score + 1.0) / 2.0
            sparse_score = semantic.sparse_cosine(sparse[q], sparse[d])
            return normalized, sparse_score, semantic.fuse_scores(normalized, sparse_score)
        zh_en = pair(0, 1)
        en_zh = pair(1, 2)
        unrelated = pair(0, 3)
        exact_en = pair(4, 1)
        threshold = SemanticSettings().default_threshold
        self.assertGreaterEqual(zh_en[2], threshold, zh_en)
        self.assertGreaterEqual(en_zh[2], threshold, en_zh)
        self.assertLess(unrelated[2], threshold, unrelated)
        self.assertGreater(zh_en[2], unrelated[2])
        self.assertGreaterEqual(exact_en[2], 0.9)
        self.assertGreater(semantic.sparse_cosine(sparse[4], sparse[1]), 0.5)
        self.assertAlmostEqual(semantic.sparse_cosine(sparse[0], sparse[1]), 0.0, places=6)

    async def test_dense_sparse_fusion_weights_cross_language_sections_and_excludes(self):
        import numpy as np

        def dense(texts):
            result = []
            for text in texts:
                value = text.casefold()
                if text.strip() == "alpha":
                    vector = [0.0, 1.0, 0.0]
                elif "alpha" in value:
                    vector = [0.0, 0.0, 1.0]
                elif "电池" in text or "battery" in value or "跨语言" in text:
                    vector = [1.0, 0.0, 0.0]
                elif "alpha" in value or "音乐" in text:
                    vector = [0.0, 1.0, 0.0]
                else:
                    vector = [0.0, 0.0, 1.0]
                result.append(np.asarray(vector, dtype=np.float32))
            return np.stack(result)

        def sparse(texts):
            rows = []
            for text in texts:
                value = text.casefold()
                row = {}
                if "电池召回" in text:
                    row = {"电池召回": 1.0}
                elif "battery recall" in value:
                    row = {"battery": 1.0, "recall": 1.0}
                elif "alpha" in value:
                    row = {"alpha": 1.0}
                elif "音乐" in text:
                    row = {"音乐": 1.0}
                rows.append(row)
            return rows

        self.assertAlmostEqual(fuse_scores(1.0, 0.0, 0.6, 0.4), 0.6)
        self.assertAlmostEqual(fuse_scores(0.0, 1.0, 0.6, 0.4), 0.4)
        self.assertAlmostEqual(fuse_scores(1.0, 0.0, 0.2, 0.8), 0.2)
        self.assertAlmostEqual(sparse_cosine({"a": 1.0}, {"a": 1.0}), 1.0)
        self.assertEqual(sparse_cosine({"a": 1.0}, {"b": 1.0}), 0.0)

        namespace = "test_hybrid_" + uuid4().hex
        owner = uuid4()
        items = [
            NewsItem(channel="feed", source="wire", title="English",
                     url="https://news.example/en", content="Battery recall announced by company"),
            NewsItem(channel="feed", source="wire", title="Chinese",
                     url="https://news.example/zh", content="电池召回正式发布"),
            NewsItem(channel="feed", source="wire", title="Alpha",
                     url="https://news.example/alpha", content="alpha only"),
            NewsItem(channel="feed", source="wire", title="Excluded",
                     url="https://news.example/ex", content="Battery recall advertisement"),
        ]
        groups = {"s1": ["电池召回"], "s2": ["alpha"]}
        topic_groups = {"topic-zh": ["s1"], "topic-alpha": ["s2"]}
        with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}), \
             patch.object(semantic, "model_bundle", return_value=SimpleNamespace(version="test-model-v1")), \
             patch.object(semantic.archive, "save"), \
             patch.object(semantic.archive, "lookup", return_value={}), \
             patch.object(semantic, "encode_dense", dense), \
             patch.object(semantic, "encode_sparse", sparse):
            try:
                results, details = rank(
                    items, owner, uuid4(), groups, 0.35, excludes=["advertisement"],
                    details=True, topic_groups=topic_groups,
                )
                # 中文关键词与英文资讯跨语言匹配，靠稠密分量；alpha 仅靠稀疏分量。
                self.assertEqual(results[0][1], ["s1"])
                self.assertEqual(results[1][1], ["s1"])
                self.assertEqual(results[2][1], ["s2"])
                self.assertEqual(results[3][1], [])
                self.assertGreater(details[0]["dense_scores"]["s1"], 0.9)
                self.assertEqual(details[0]["sparse_scores"]["s1"], 0.0)
                self.assertGreater(details[2]["sparse_scores"]["s2"], 0.9)
                self.assertAlmostEqual(details[2]["dense_scores"]["s2"], 0.5)
                self.assertGreater(details[0]["topic_scores"]["topic-zh"], 0.5)
                self.assertAlmostEqual(details[0]["dense_weight"], 0.6)
                self.assertAlmostEqual(details[0]["sparse_weight"], 0.4)

                # 改变权重会改变排序：仅稀疏命中的 alpha 在稀疏权重更高时胜出。
                adjusted = rank(
                    [items[0], items[2]], owner, uuid4(), groups, 0.5,
                    dense_weight=0.2, sparse_weight=0.8,
                )
                self.assertEqual(adjusted[0][1], [])
                self.assertEqual(adjusted[1][1], ["s2"])
                # 反向跨语言：英文关键词匹配中文正文。
                reverse, reverse_details = rank(
                    [items[1]], owner, uuid4(), {"s1": ["battery recall"]}, 0.5, details=True,
                )
                self.assertEqual(reverse[0][1], ["s1"])
                self.assertGreater(reverse_details[0]["dense_scores"]["s1"], 0.9)
                # Redis 分别缓存稠密和稀疏向量，Key 含模型版本与类型。
                from redis import Redis
                from config.api_settings import QueueSettings
                client = Redis.from_url(QueueSettings().redis_url.get_secret_value())
                keys = [key.decode() for key in client.scan_iter(f"{namespace}:*")]
                client.close()
                self.assertTrue(any("test-model-v1" in key and "dense:vectors" in key for key in keys), keys)
                self.assertTrue(any("test-model-v1" in key and "sparse:vectors" in key for key in keys), keys)
                # 缓存命中后不能再次调用任一编码器。
                async def refresh_without_encode():
                    pass
                with patch.object(semantic, "encode_dense", side_effect=AssertionError("dense 应命中缓存")), \
                     patch.object(semantic, "encode_sparse", side_effect=AssertionError("sparse 应命中缓存")):
                    cached = rank(items[:1], owner, uuid4(), {"s1": ["电池召回"]}, 0.5)
                self.assertEqual(cached[0][1], ["s1"])
            finally:
                with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}):
                    cleanup_keys(namespace)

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
            cache = semantic.UserContentCache()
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

    async def test_workflow_bodies_reuses_current_user_postgres_history_and_backfills_redis(self):
        namespace = "test_local_url_" + uuid4().hex
        url = "https://news.example/cached?utm_source=x#frag"
        item = NewsItem(channel="feed", source="wire", title="标题", url=url, content="",
                        observed_at=now())
        history_run = uuid4()
        await submit_run(self.sessions, {"fixture": "history"}, history_run, owner_id=self.owner)
        await begin_run(self.sessions, history_run, {"fixture": "history"})
        history_item = item.model_copy(update={"content": "PostgreSQL 历史正文 KEEP"})
        async with self.sessions.begin() as session:
            await save_collected_news(session, history_run, now(), [history_item], [history_item],
                                      [FilterOutcome(index=0, status="kept", reason="history")])
        run, version = await self.make_run()
        crawl = self.crawl.model_copy(update={"local_fetch_fallback": False})
        async def check():
            return None
        with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}):
            try:
                with patch.object(semantic, "_server_public_page",
                                  side_effect=AssertionError("用户任务不应服务器回退")), \
                     patch.object(semantic, "hydrate", side_effect=AssertionError("不是旧 hydrate 前置判断")):
                    with local_execution(self.sessions, run, version, "workflow"):
                        result = await workflow_bodies([item], self.sessions, self.owner, crawl, check)
                    self.assertEqual(result[0].content, "PostgreSQL 历史正文 KEEP")
                    self.assertEqual(result[0].title, "标题")
                    async with self.sessions() as session:
                        jobs_count = (await session.execute(select(func.count()).select_from(device_jobs))).scalar_one()
                    self.assertEqual(jobs_count, 0, "历史正文命中后不派发本机 URL 读取任务")
                    from redis import Redis
                    from config.api_settings import QueueSettings
                    client = Redis.from_url(QueueSettings().redis_url.get_secret_value())
                    key = f"{namespace}:user_content:{self.owner}:{semantic.archive.digest('https://news.example/cached')}"
                    self.assertTrue(client.exists(key))
                    self.assertGreater(client.ttl(key), 0)
                    self.assertFalse(any(b":lock" in k for k in client.scan_iter(f"{namespace}:*")))
                    client.close()
                    # 另一个用户不能复用该历史正文，也不能回退服务器抓取。
                    other_owner = uuid4()
                    other_item = NewsItem(channel="feed", source="wire", title="标题",
                                          url="https://news.example/cached-other", content="", observed_at=now())
                    errors = []
                    async def report(error):
                        errors.append(error)
                    other = await workflow_bodies([other_item], self.sessions, other_owner, crawl, check,
                                                  on_error=report)
                    self.assertEqual(other[0].content, "")
                    self.assertEqual(errors[0].stage, "content")
            finally:
                with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}):
                    cleanup_keys(namespace)

    async def test_offline_device_does_not_fall_back_to_server_and_user_cache_is_not_shared(self):
        namespace = "test_user_cache_" + uuid4().hex
        url = "https://news.example/fallback?utm_source=a"
        crawl = self.crawl.model_copy(update={"local_fetch_fallback": True, "user_content_cache_ttl": 60})
        other_owner = uuid4()
        item_a = NewsItem(channel="feed", source="wire", title="A", url=url, content="", observed_at=now())
        item_b = item_a.model_copy()
        fetch_calls = []
        async def download(url_arg, settings):
            fetch_calls.append(url_arg)
            return b"<html><head><title>Server</title></head><body>Server Fallback Body</body></html>", url_arg, 1
        async def check():
            return None
        with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}):
            try:
                with patch("src.news.public_feed.download_feed", download):
                    first = await workflow_bodies([item_a], self.sessions, self.owner, crawl, check)
                    second_item = NewsItem(channel="feed", source="wire", title="A",
                                           url="https://news.example/fallback?utm_source=b",
                                           content="", observed_at=now())
                    second = await workflow_bodies([second_item], self.sessions, self.owner, crawl, check)
                    third = await workflow_bodies([item_b], self.sessions, other_owner, crawl, check)
                self.assertEqual(first[0].content, "")
                self.assertEqual(second[0].content, "")
                self.assertEqual(third[0].content, "")
                self.assertEqual(fetch_calls, [], "用户设备离线时不能默认回退服务器抓取")
            finally:
                with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}):
                    cleanup_keys(namespace)

    async def test_workflow_pipeline_uses_local_worker_and_persists_only_kept_filtered_news(self):
        namespace = "test_pipeline_" + uuid4().hex
        section = str(uuid4())
        keyword = {"threshold": 0.5, "name": "本机正文主题", "topics": [{
            "id": str(uuid4()), "title": "本机正文主题",
            "sections": [{"id": section, "title": "相关小标题", "keywords": ["alpha"]}],
        }]}
        crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            platforms=PlatformSettings(enabled=False),
            RAJ=RAJSettings(feeds=[RAJSource(id="wire", name="Wire", url="https://wire.example/feed")]),
            interval=0, concurrency=2, local_fetch_timeout=5, local_fetch_fallback=False,
            user_content_cache_ttl=60,
        )
        posts = [
            {"id": "a", "title": "A", "url": "https://news.example/a?utm_source=x"},
            {"id": "b", "title": "B", "url": "https://news.example/b"},
        ]
        def feed(request):
            return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": posts})
        def fake_rank(items, owner, run_id, groups, threshold, excludes=(), *, require_body=False,
                      details=False, topic_groups=None, **kwargs):
            section_id = next(iter(groups))
            results = []
            details_rows = []
            for item in items:
                hit = "/a" in str(item.url)
                body = "本地 Worker 返回的相关正文" if hit else "本地 Worker 返回的无关正文"
                results.append((item.model_copy(update={"content": body}), [section_id] if hit else [],
                                body, 0.8 if hit else 0.1))
                details_rows.append({
                    "matched_tags": [section_id] if hit else [], "tags": [section_id] if hit else [],
                    "duplicate": False, "has_body": True, "require_body": True, "exclude_hit": False,
                    "missing_body": False, "score": 0.8 if hit else 0.1,
                    "dense_scores": {section_id: 0.8 if hit else 0.1},
                    "sparse_scores": {section_id: 0.0}, "topic_scores": {section_id: 0.8 if hit else 0.1},
                    "topic_dense_scores": {}, "topic_sparse_scores": {},
                    "dense_weight": 0.6, "sparse_weight": 0.4, "model_version": "fake",
                })
            return (results, details_rows) if details else results

        async def worker():
            served = set()
            for _ in range(250):
                job = (await self.exchange({})).json()
                if job and job["job_id"] not in served:
                    served.add(job["job_id"])
                    url = job["url"]
                    content = "本地 Worker 返回的相关正文" if "/a" in url else "本地 Worker 返回的无关正文"
                    await self.exchange({
                        "job_id": job["job_id"], "claim": job["claim"], "ok": True,
                        "run_id": job["run_id"], "execution_version": job["execution_version"],
                        "url": url, "items": [{"title": url.rsplit("/", 1)[-1], "url": url,
                                               "content": content}],
                    })
                    if len(served) >= 2:
                        return
                await asyncio.sleep(0.05)
            raise AssertionError("未领取到两个本机读取任务")
        with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}), \
             patch("src.service.extraction_service.CrawlSettings.load", return_value=crawl), \
             patch("src.news.semantic.rank", side_effect=fake_rank), \
             patch("src.news.semantic._server_public_page",
                   side_effect=AssertionError("本机可用时不应服务器回退")), \
             patch("src.news.semantic.archive.save"), \
             patch("src.news.semantic.archive.lookup", return_value={}):
            try:
                response = await self.client.post(
                    "/api/runs", headers=self.web_headers,
                    json={"task_type": "workflow", "source_ids": ["wire"],
                          "keyword": keyword, "max_items": 10},
                )
                self.assertEqual(response.status_code, 202, response.text)
                run = UUID(response.json()["run_id"])
                await asyncio.gather(
                    execute_run(run, session_factory=self.sessions,
                                transport=httpx.MockTransport(feed)),
                    worker(),
                )
                async with self.sessions() as session:
                    rows = (await session.execute(select(news_items).where(
                        news_items.c.owner_id == self.owner))).mappings().all()
                    observations = (await session.execute(select(collection_observations).where(
                        collection_observations.c.run_id == run))).mappings().all()
                self.assertEqual(len(rows), 1)
                self.assertIn("/a", rows[0]["url"])
                self.assertEqual(rows[0]["content"], "本地 Worker 返回的相关正文")
                self.assertEqual(len(observations), 1)
                self.assertEqual(observations[0]["filter_status"], "kept")
                self.assertEqual(observations[0]["position"], 1)
                self.assertEqual(rows[0]["title"], "a")
            finally:
                with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}):
                    cleanup_keys(namespace)


if __name__ == "__main__":
    unittest.main()
