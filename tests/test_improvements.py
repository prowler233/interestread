"""验证账户邮件、关键词输入、Workflow 选择、分阶段诊断、采集上限、边采集边入库与 URL 身份。"""
import asyncio
import json
import os
import re
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import httpx
from alembic import command
from alembic.config import Config
from pydantic import SecretStr, ValidationError
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from config.connect_settings import DatabaseSettings
from config.crawl_settings import (
    CrawlSettings, NewsNowSettings, PlatformSettings, PlatformSource, RAJSettings, RAJSource,
)
from config.filter_settings import FilterSettings, KeywordSettings
from src.db.batch_writer import NewsBatchWriter
from src.db.database import ExecutionLost, now
from src.db.tables import collection_observations, metadata, news_items, processing_runs
from src.news.collect import OpenCliAuthError, collect_result
from src.news.enrich import item_identity
from src.news.parse import NewsItem, normalize_url
from src.news.semantic import clear_public_content_cache, workflow_bodies
from src.schemas import RunCreate, UserPreferencesBody, VerifyCode
from src.service import recovery_service
from src.service.account_service import InvalidSession
from src.service.extraction_service import prepare_run
from src.service.run_service import begin_run, require_run, submit_run
from src.worker import execute_run
from test_accounts import AccountDatabaseFixture


ROOT = Path(__file__).resolve().parents[1]


class ImprovementUnitTests(unittest.IsolatedAsyncioTestCase):
    def test_five_digit_codes_allow_leading_zero_and_strict_validation(self):
        with patch("src.service.recovery_service.secrets.randbelow", return_value=3821):
            self.assertEqual(recovery_service.generate_code(), "03821")
        with patch("src.service.recovery_service.secrets.randbelow", return_value=0):
            self.assertEqual(recovery_service.generate_code(), "00000")
        self.assertEqual(VerifyCode(code="03821").code.get_secret_value(), "03821")
        for bad in ("1234", "123456", "12a45", "１２３４５", " 03821", "03821\n"):
            with self.subTest(bad=bad), self.assertRaises(ValidationError):
                VerifyCode(code=bad)
        for bad in ("1234", "123456", "12a45", "03821\n", " 03821"):
            with self.subTest(bad=bad), self.assertRaises(InvalidSession):
                recovery_service.validate_code(bad)

    def test_code_email_has_html_and_plain_versions(self):
        message = recovery_service.code_message(
            "user@example.org", "03821", "bind", "InterestRead <no-reply@example.org>",
        )
        self.assertEqual(message["Subject"], "InterestRead · 绑定恢复邮箱")
        self.assertEqual(message["From"], "InterestRead <no-reply@example.org>")
        self.assertEqual(message["To"], "user@example.org")
        self.assertEqual(message.get_content_type(), "multipart/alternative")
        plain = message.get_body(preferencelist=("plain",)).get_content()
        html = message.get_body(preferencelist=("html",)).get_content()
        for text in ("InterestRead", "绑定恢复邮箱", "03821", "10 分钟", "仅可使用一次", "请勿向他人提供"):
            self.assertIn(text, plain)
        for text in ("InterestRead", "绑定恢复邮箱", "03821", "10 分钟", "安全提示", "请勿向任何人透露"):
            self.assertIn(text, html)

    def test_send_code_uses_multipart_message(self):
        settings = SimpleNamespace(
            smtp_enabled=True, smtp_host="smtp.example.org", smtp_port=465,
            smtp_timeout=5, smtp_username="bot", smtp_password=SecretStr("pw"),
            smtp_from_email="InterestRead <bot@example.org>",
        )
        with (
            patch.object(recovery_service, "ConnectSettings", return_value=settings),
            patch("src.service.recovery_service.smtplib.SMTP_SSL") as smtp,
            patch("src.service.recovery_service.ssl.create_default_context"),
        ):
            recovery_service.send_code("user@example.org", "03821", "reset")
            server = smtp.return_value.__enter__.return_value
            server.login.assert_called_once_with("bot", "pw")
            message = server.send_message.call_args.args[0]
        self.assertEqual(message.get_content_type(), "multipart/alternative")
        self.assertIn("03821", message.get_body(("plain",)).get_content())
        self.assertIn("03821", message.get_body(("html",)).get_content())

    def test_exclude_keywords_normalize_and_frontend_textarea_contract(self):
        self.assertEqual(KeywordSettings(exclude=[" 广告 ", "广告", "推广"]).exclude, ["广告", "推广"])
        with self.assertRaises(ValidationError):
            KeywordSettings(exclude=[" "])
        body = UserPreferencesBody(keyword={"exclude": [" alpha ", "alpha", "beta"]})
        self.assertEqual(body.keyword.exclude, ["alpha", "beta"])
        source = (ROOT / "frontend/src/Account.vue").read_text(encoding="utf-8")
        self.assertIn('id="excludeKeywords"', source)
        self.assertEqual(source.count("<textarea"), 2)  # 包含关键词（旧格式）与排除关键词各一个。
        self.assertIn(r".split(/[\r\n,，;；]+/)", source)
        self.assertIn("new Set(", source)
        self.assertIn("exclude: excludeWords(exclude.value)", source)
        self.assertIn('<WorkflowEditor v-model="draft" />', source)

    def test_sources_bar_layout_contract(self):
        css = (ROOT / "frontend/src/style.css").read_text(encoding="utf-8")
        bar = re.search(r"\.bar\s*\{([^}]*)\}", css, re.S)
        self.assertIsNotNone(bar)
        self.assertIn("minmax(0, 1fr) auto auto", bar.group(1))
        self.assertNotIn("28px", bar.group(1))
        self.assertIn("white-space: nowrap", css)
        sources = (ROOT / "frontend/src/Sources.vue").read_text(encoding="utf-8")
        self.assertIn("@media (max-width: 680px)", sources)
        self.assertIn("flex-wrap: wrap", sources)
        self.assertIn("source-bar", sources)
        bulk = (ROOT / "frontend/src/BulkSelect.vue").read_text(encoding="utf-8")
        self.assertIn("bulk-select", bulk)
        self.assertIn('class="soft bulk-select"', bulk)

    async def test_collection_failure_classification_and_empty_source(self):
        feeds = [
            RAJSource(id="rate", name="Rate", url="https://rate.example/feed"),
            RAJSource(id="timeout", name="Timeout", url="https://timeout.example/feed"),
            RAJSource(id="bad", name="Bad", url="https://bad.example/feed"),
            RAJSource(id="empty", name="Empty", url="https://empty.example/feed"),
        ]
        crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            platforms=PlatformSettings(enabled=False), RAJ=RAJSettings(feeds=feeds),
            interval=0, retries=0, concurrency=4,
        )

        def handler(request):
            host = request.url.host
            if host == "rate.example":
                return httpx.Response(429)
            if host == "timeout.example":
                raise httpx.ReadTimeout("slow", request=request)
            if host == "bad.example":
                return httpx.Response(200, text="not a feed")
            return httpx.Response(200, json={
                "version": "https://jsonfeed.org/version/1", "items": [],
            })

        errors = []

        async def report(error):
            errors.append(error)

        result = await collect_result(crawl, transport=httpx.MockTransport(handler), on_error=report)
        failures = {failure.source_id: failure for failure in result.failures}
        self.assertEqual(failures["rate"].stage, "fetch")
        self.assertEqual(failures["rate"].http_status, 429)
        self.assertIn("429", failures["rate"].reason)
        self.assertEqual(failures["timeout"].stage, "fetch")
        self.assertIn("超时", failures["timeout"].reason)
        self.assertEqual(failures["bad"].stage, "parse")
        self.assertIn("无法解析", failures["bad"].reason)
        self.assertNotIn("empty", failures)
        self.assertNotIn("empty", [error.source_id for error in errors])
        self.assertEqual(next(s for s in result.source_results if s.source_id == "empty").status, "empty")

    async def test_opencli_auth_failure_classification(self):
        source = PlatformSource(
            id="search", name="Search", site="example", command="search",
            args=["{query}"], fields={"title": "title", "url": "url"},
        )
        crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            RAJ=RAJSettings(enabled=False),
            platforms=PlatformSettings(enabled=True, sources=[source]), interval=0,
        )

        async def fail(*args, **kwargs):
            raise OpenCliAuthError("OpenCLI 未登录或登录已失效")

        with patch("src.news.collect.fetch_source", fail):
            result = await collect_result(crawl, search_queries={"search": ["q"]})
        failure = result.failures[0]
        self.assertEqual((failure.stage, failure.error_type), ("fetch", "OpenCliAuthError"))
        self.assertIn("未登录", failure.reason)

    async def test_workflow_bodies_reports_content_failures_and_ssrf_block(self):
        crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            RAJ=RAJSettings(enabled=False), platforms=PlatformSettings(enabled=False),
            interval=0, public_content_cache_ttl=0,
        )
        item = NewsItem(channel="feed", source="wire", title="A",
                        url="https://public.example/a", content="")
        private = NewsItem(channel="feed", source="wire", title="Private",
                           url="http://127.0.0.1/private", content="")
        reported = []

        async def report(error):
            reported.append(error)

        async def fake_hydrate(items, sessions, owner):
            return items

        async def fake_check():
            return None

        async def timeout(url, settings):
            raise httpx.ReadTimeout("slow", request=httpx.Request("GET", str(url)))

        async def must_not_fetch(url, settings):
            raise AssertionError("SSRF 地址不应发起请求")

        with (
            patch("src.news.semantic.hydrate", fake_hydrate),
            patch("src.news.public_feed.download_feed", timeout),
        ):
            result = await workflow_bodies([item], None, None, crawl, fake_check, on_error=report)
        self.assertEqual(result[0].content, "")
        error = reported[0]
        self.assertEqual((error.stage, error.source_id), ("content", "wire"))
        self.assertEqual(error.error_type, "ReadTimeout")
        self.assertIn("超时", error.reason)
        reported.clear()
        with (
            patch("src.news.semantic.hydrate", fake_hydrate),
            patch("src.news.public_feed.download_feed", must_not_fetch),
        ):
            result = await workflow_bodies([private], None, None, crawl, fake_check, on_error=report)
        self.assertEqual(result[0].content, "")
        self.assertEqual(reported[0].stage, "content")
        self.assertIsInstance(reported[0].error_type, str)

    async def test_public_content_cache_singleflight_ttl_and_domain_limit(self):
        namespace = "test_cache_" + uuid4().hex
        owner_a, owner_b = uuid4(), uuid4()
        cache_crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            RAJ=RAJSettings(enabled=False), platforms=PlatformSettings(enabled=False),
            interval=0, public_content_cache_ttl=60, public_content_lock_seconds=3,
        )

        async def fake_check():
            return None

        async def fake_hydrate(items, sessions, owner):
            return items

        calls = []
        active = peak = 0

        async def fake_download(url, settings):
            nonlocal active, peak
            calls.append(str(url))
            active += 1
            peak = max(peak, active)
            try:
                await asyncio.sleep(0.05)
                return b"<html><body>Public body 123</body></html>", str(url), 1
            finally:
                active -= 1

        urls = [
            "https://cache.example/a?utm_source=one",
            "https://cache.example/a?utm_source=two",
            "https://cache.example/ttl",
        ]
        try:
            with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}):
                item_a = NewsItem(channel="feed", source="wire", title="A",
                                  url=urls[0], content="")
                item_b = NewsItem(channel="feed", source="wire", title="B",
                                  url=urls[1], content="")
                with (
                    patch("src.news.semantic.hydrate", fake_hydrate),
                    patch("src.news.public_feed.download_feed", fake_download),
                ):
                    out = await asyncio.gather(
                        workflow_bodies([item_a], None, owner_a, cache_crawl, fake_check),
                        workflow_bodies([item_b], None, owner_b, cache_crawl, fake_check),
                    )
                self.assertEqual(calls, ["https://cache.example/a"])
                self.assertIn("Public body 123", out[0][0].content)
                self.assertIn("Public body 123", out[1][0].content)
                ttl_crawl = cache_crawl.model_copy(update={"public_content_cache_ttl": 1,
                                                            "public_content_lock_seconds": 1})
                ttl_item = NewsItem(channel="feed", source="wire", title="TTL",
                                    url=urls[2], content="")
                with (
                    patch("src.news.semantic.hydrate", fake_hydrate),
                    patch("src.news.public_feed.download_feed", fake_download),
                ):
                    await workflow_bodies([ttl_item], None, owner_a, ttl_crawl, fake_check)
                    await asyncio.sleep(1.15)
                    await workflow_bodies([ttl_item], None, owner_a, ttl_crawl, fake_check)
                self.assertEqual(calls.count("https://cache.example/ttl"), 2)
                # 域名并发限制：关闭缓存后同域 3 个页面仍最多 1 个同时在抓取。
                calls.clear()
                peak = 0
                nocache = cache_crawl.model_copy(update={
                    "public_content_cache_ttl": 0, "public_content_domain_concurrency": 1,
                    "concurrency": 3,
                })
                items = [NewsItem(channel="feed", source="wire", title=f"D{i}",
                                  url=f"https://limit.example/{i}", content="") for i in range(3)]
                with (
                    patch("src.news.semantic.hydrate", fake_hydrate),
                    patch("src.news.public_feed.download_feed", fake_download),
                ):
                    await workflow_bodies(items, None, owner_a, nocache, fake_check)
                self.assertEqual(peak, 1)
        finally:
            with patch.dict(os.environ, {"TASK_QUEUE_NAME": namespace}):
                await clear_public_content_cache(urls + [f"https://limit.example/{i}" for i in range(3)],
                                                 namespace=namespace)

    async def test_platform_search_and_max_items_stop_new_requests(self):
        source = PlatformSource(
            id="search", name="Search", site="example", command="search",
            args=["{query}"], fields={"title": "title", "url": "url"}, limit=30,
        )
        crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            RAJ=RAJSettings(enabled=False),
            platforms=PlatformSettings(enabled=True, sources=[source]), interval=0,
        )
        calls = []

        async def fake_opencli(settings, target):
            calls.append(target.query)
            return json.dumps({"ok": True, "data": [
                {"title": target.query + " one", "url": f"https://s.example/{target.query}/1"},
                {"title": target.query + " two", "url": f"https://s.example/{target.query}/2"},
            ]}).encode()

        chunks = []

        async def on_items(index, source_arg, items):
            chunks.append([item.title for item in items])

        with patch("src.news.collect._opencli", fake_opencli):
            result = await collect_result(
                crawl, search_queries={"search": ["q1", "q2", "q3"]}, max_items=2,
            )
        self.assertEqual(calls, ["q1"])
        self.assertEqual(len(result.items), 2)
        self.assertEqual(result.unique_url_count, 2)
        self.assertEqual([s.status for s in result.source_results], ["success"])
        calls.clear()
        chunks.clear()
        with patch("src.news.collect._opencli", fake_opencli):
            result = await collect_result(
                crawl, search_queries={"search": ["q1", "q2"]}, on_items=on_items,
            )
        self.assertEqual(calls, ["q1", "q2"])
        self.assertEqual([len(chunk) for chunk in chunks], [2, 2])
        self.assertEqual(len(result.items), 4)

    async def test_collection_max_items_counts_normalized_unique_and_skips_sources(self):
        feeds = [
            RAJSource(id="a", name="A", url="https://a.example/feed"),
            RAJSource(id="b", name="B", url="https://b.example/feed"),
            RAJSource(id="c", name="C", url="https://c.example/feed"),
        ]
        crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            platforms=PlatformSettings(enabled=False), RAJ=RAJSettings(feeds=feeds),
            interval=0, concurrency=1, retries=0,
        )
        requested = []

        def handler(request):
            requested.append(request.url.host)
            if request.url.host == "a.example":
                items = [
                    {"id": "a1", "title": "A one", "url": "https://news.example/a?utm_source=x"},
                    {"id": "a2", "title": "A two", "url": "https://news.example/a?utm_source=y"},
                ]
            elif request.url.host == "b.example":
                items = [
                    {"id": "b1", "title": "B one", "url": "https://news.example/b"},
                    {"id": "b2", "title": "B two", "url": "https://news.example/c"},
                ]
            else:
                items = [{"id": "c1", "title": "C", "url": "https://news.example/c"}]
            return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": items})

        result = await collect_result(crawl, transport=httpx.MockTransport(handler), max_items=2)
        self.assertEqual(requested, ["a.example", "b.example"])
        self.assertEqual(result.unique_url_count, 2)
        self.assertEqual(result.max_items_limited_count, 1)
        self.assertEqual(len(result.items), 3)
        self.assertEqual([status.status for status in result.source_results], ["success", "success", "skipped"])
        self.assertEqual(result.source_results[2].skipped_reason, "max_items")

    def test_diagnostics_do_not_misclassify_normal_exclusions_as_failures(self):
        from src.service.extraction_service import build_diagnostics
        from src.news.collect import CollectionResult, CollectionSourceResult
        from src.news.filter import FilterOutcome

        collection = CollectionResult(
            items=[NewsItem(channel="feed", source="wire", title="A", url="https://x.example/a")],
            source_results=[CollectionSourceResult(
                source_id="wire", channel="feed", status="empty", raw_count=0, valid_count=0,
                skipped_count=0, skip_reasons={},
            )],
            unique_url_count=1,
        )
        outcomes = [FilterOutcome(index=0, status="excluded", reason="命中排除关键词")]
        diag = build_diagnostics(
            collection, outcomes, {"filter": {"kept": 0, "excluded": 1, "insufficient": 0, "failed": 0}},
            [], {"enrich_failed_count": 0}, {"kept": 0, "excluded": 1, "failed": 0},
            {"considered": 1, "kept": 0, "below_threshold": 0, "duplicate": 0,
             "excluded_by_keyword": 1, "missing_body": 0}, None, 10,
        )
        self.assertEqual(diag["failure_count"], 0)
        self.assertEqual(diag["funnel"]["keyword"]["excluded"], 1)
        self.assertEqual(diag["funnel"]["sources"]["empty"], 1)
        self.assertEqual(diag["funnel"]["semantic"]["excluded_by_keyword"], 1)
        self.assertEqual(diag["not_kept_reasons"], {"命中排除关键词": 1})


class BatchWriterPostgresTests(AccountDatabaseFixture):
    async def new_run(self):
        run = uuid4()
        snapshot = {"fixture": "batch_writer"}
        await submit_run(self.sessions, snapshot, run)
        version, _ = await begin_run(self.sessions, run, snapshot)
        return run, version

    def item(self, index):
        return NewsItem(channel="feed", source="batch", title=f"Title {index}",
                        url=f"https://batch.example/{index}", content=f"Body {index}",
                        observed_at=now())

    async def count(self, run):
        async with self.sessions() as session:
            total = (await session.execute(select(func.count()).select_from(collection_observations).where(
                collection_observations.c.run_id == run))).scalar_one()
            statuses = (await session.execute(select(collection_observations.c.filter_status).where(
                collection_observations.c.run_id == run))).scalars().all()
        return total, statuses

    async def test_three_second_trigger_hundred_items_trigger_and_close_flush(self):
        run, version = await self.new_run()
        writer = NewsBatchWriter(self.sessions, run, version, batch_size=100, flush_interval=3.0)
        await writer.start()
        await writer.submit(1, self.item(1))
        await asyncio.sleep(3.15)
        total, statuses = await self.count(run)
        self.assertEqual(total, 1)
        self.assertEqual(statuses, ["pending"])
        writer.flush_interval = 60
        for position in range(2, 102):
            await writer.submit(position, self.item(position))
        for _ in range(100):
            if writer.written_items >= 101:
                break
            await asyncio.sleep(0.02)
        self.assertGreaterEqual(writer.written_items, 101)
        self.assertEqual((await self.count(run))[0], 101)
        await writer.submit(102, self.item(102))
        await writer.submit(103, self.item(103))
        await writer.close()
        total, statuses = await self.count(run)
        self.assertEqual(total, 103)
        self.assertEqual(set(statuses), {"pending"})
        self.assertEqual(writer.written_items, 103)

    async def test_write_failure_retries_and_lost_lease_does_not_commit(self):
        run, version = await self.new_run()
        original = __import__("src.db.batch_writer", fromlist=["save_pending_batch"]).save_pending_batch
        calls = 0

        async def flaky(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("temporary database failure")
            return await original(*args, **kwargs)

        writer = NewsBatchWriter(self.sessions, run, version, batch_size=1, flush_interval=60,
                                 retries=2, retry_delay=0.01)
        with patch("src.db.batch_writer.save_pending_batch", flaky):
            await writer.start()
            await writer.submit(1, self.item(1))
            await writer.flush()
            await writer.close()
        self.assertEqual(calls, 2)
        self.assertEqual(writer.written_items, 1)
        self.assertEqual((await self.count(run))[0], 1)
        run2, version2 = await self.new_run()
        writer2 = NewsBatchWriter(self.sessions, run2, version2, batch_size=1, flush_interval=60)
        await writer2.start()
        await writer2.submit(1, self.item(2))
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == run2).values(
                execution_version=version2 + 1))
        with self.assertRaises(ExecutionLost):
            await writer2.close()
        self.assertEqual((await self.count(run2))[0], 0)


class WorkflowDeliveryTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.alice = await self.register("alice")
        self.bob = await self.register("bob")
        self.aid, self.bid = UUID(self.alice["id"]), UUID(self.bob["id"])
        self.ah, self.bh = self.headers(await self.login("alice")), self.headers(await self.login("bob"))
        self.crawl = CrawlSettings(
            _env_file=None, newsnow=NewsNowSettings(enabled=False),
            platforms=PlatformSettings(enabled=False), interval=0, retries=0, concurrency=2,
            RAJ=RAJSettings(feeds=[
                RAJSource(id="wire", name="Wire", url="https://wire.example/feed", limit=100),
                RAJSource(id="other", name="Other", url="https://other.example/feed", limit=100),
            ]),
        )
        self.enterContext(patch("src.service.extraction_service.CrawlSettings.load", return_value=self.crawl))

    def feed_handler(self, wire_items, other_items=None):
        def handler(request):
            items = wire_items if request.url.host == "wire.example" else (other_items or [])
            return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": items})
        return handler

    async def create_workflow(self, headers, *, source_ids=("wire",), handler=None, **extra):
        body = {
            "task_type": "workflow", "source_ids": list(source_ids),
            "keyword": {"include": [], "exclude": []},
        }
        body.update(extra)
        response = await self.client.post("/api/runs", headers=headers, json=body)
        self.assertEqual(response.status_code, 202, response.text)
        run = UUID(response.json()["run_id"])
        if handler is not None:
            await execute_run(run, session_factory=self.sessions, transport=httpx.MockTransport(handler))
        return run

    async def test_workflow_topic_selection_single_and_multiple(self):
        t1 = {"id": str(uuid4()), "title": "Topic One", "sections": [
            {"id": str(uuid4()), "title": "Section A", "keywords": ["alpha", "beta"]}]}
        t2 = {"id": str(uuid4()), "title": "Topic Two", "sections": [
            {"id": str(uuid4()), "title": "Section B", "keywords": ["gamma"]}]}
        saved = await self.client.put("/api/me/preferences", headers=self.ah, json={
            "default_task_type": "workflow", "source_ids": ["wire", "other"],
            "keyword": {"name": "My Workflow", "threshold": 0.7, "include": [], "exclude": ["广告"],
                        "topics": [t1, t2]},
            "notification_email": None,
        })
        self.assertEqual(saved.status_code, 200, saved.text)
        single = await self.create_workflow(self.ah, keyword={
            "name": t1["title"], "threshold": 0.7, "topics": [t1],
            "include": [], "exclude": ["广告"],
        }, max_items=500)
        row = await require_run(self.sessions, single, owner_id=self.aid)
        snapshot = row["config_snapshot"]
        self.assertEqual([topic["id"] for topic in snapshot["filter"]["keyword"]["topics"]], [t1["id"]])
        self.assertEqual(snapshot["filter"]["keyword"]["name"], "Topic One")
        self.assertEqual(snapshot["filter"]["keyword"]["threshold"], 0.7)
        self.assertEqual(snapshot["filter"]["keyword"]["exclude"], ["广告"])
        self.assertEqual(snapshot["max_items"], 500)
        page = (await self.client.get("/api/runs", headers=self.ah)).json()
        item = next(run for run in page["items"] if run["run_id"] == str(single))
        self.assertEqual(item["task_title"], "Topic One")
        multiple = await self.create_workflow(self.ah, keyword={
            "threshold": 0.7, "topics": [t1, t2], "include": [], "exclude": ["广告"],
        })
        row = await require_run(self.sessions, multiple, owner_id=self.aid)
        snapshot = row["config_snapshot"]
        self.assertEqual([topic["id"] for topic in snapshot["filter"]["keyword"]["topics"]],
                         [t1["id"], t2["id"]])
        self.assertEqual(snapshot["filter"]["keyword"]["name"], "Topic One、Topic Two")
        self.assertEqual(snapshot["max_items"], 200)
        page = (await self.client.get("/api/runs", headers=self.ah)).json()
        item = next(run for run in page["items"] if run["run_id"] == str(multiple))
        self.assertEqual(item["task_title"], "Topic One、Topic Two")
        inherited = await self.create_workflow(self.ah, keyword={"topics": [t2]})
        row = await require_run(self.sessions, inherited, owner_id=self.aid)
        self.assertEqual(row["config_snapshot"]["filter"]["keyword"]["threshold"], 0.7)
        self.assertEqual(row["config_snapshot"]["filter"]["keyword"]["exclude"], ["广告"])
        self.assertEqual(row["config_snapshot"]["filter"]["keyword"]["name"], "Topic Two")
        for bad in (0, 5001):
            response = await self.client.post("/api/runs", headers=self.ah, json={
                "task_type": "workflow", "max_items": bad,
            })
            self.assertEqual(response.status_code, 422)

    async def test_url_identity_tracking_params_title_change_user_and_multi_source(self):
        def wire(title, url):
            return self.feed_handler([{"id": "x", "title": title, "url": url,
                                       "content_text": "Body text"}])

        run1 = await self.create_workflow(self.ah, handler=wire(
            "Old title", "https://news.example/a?utm_source=x#frag"))
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.aid))).mappings().all()
        self.assertEqual(len(rows), 1)
        news_id = rows[0]["id"]
        self.assertEqual(rows[0]["normalized_url"], "https://news.example/a")
        self.assertIn("utm_source=x", rows[0]["url"])
        run2 = await self.create_workflow(self.ah, handler=wire(
            "New title", "https://news.example/a?utm_source=y"))
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.aid))).mappings().all()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["id"], news_id)
            self.assertEqual(rows[0]["title"], "New title")
            self.assertEqual(rows[0]["normalized_url"], "https://news.example/a")
            observations = (await session.execute(select(collection_observations).where(
                collection_observations.c.news_item_id == news_id).order_by(
                    collection_observations.c.run_id, collection_observations.c.position))).mappings().all()
        self.assertEqual(len(observations), 2)
        self.assertEqual({o["run_id"] for o in observations}, {run1, run2})
        self.assertTrue(all(o["news_item_id"] == news_id for o in observations))
        handler3 = self.feed_handler(
            [{"id": "w", "title": "Wire title", "url": "https://news.example/a?utm_source=w"}],
            [{"id": "o", "title": "Other title", "url": "https://news.example/a?utm_source=o"}],
        )
        run3 = await self.create_workflow(self.ah, source_ids=("wire", "other"), handler=handler3)
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.aid))).mappings().all()
            self.assertEqual(len(rows), 1)
            run3_obs = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run3).order_by(
                    collection_observations.c.position))).mappings().all()
            self.assertEqual(len(run3_obs), 2)
            self.assertEqual([o["position"] for o in run3_obs], [1, 2])
            self.assertEqual([o["source_id"] for o in run3_obs], ["wire", "other"])
            self.assertTrue(all(o["news_item_id"] == news_id for o in run3_obs))
        run4 = await self.create_workflow(self.bh, handler=wire(
            "Bob title", "https://news.example/a?utm_source=bob"))
        async with self.sessions() as session:
            bob_rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.bid))).mappings().all()
        self.assertEqual(len(bob_rows), 1)
        self.assertNotEqual(bob_rows[0]["id"], news_id)
        self.assertEqual(bob_rows[0]["normalized_url"], "https://news.example/a")
        self.assertNotEqual((await self.client.get(f"/api/news/{news_id}", headers=self.bh)).status_code, 200)
        self.assertIsNotNone(run4)

    async def test_streaming_pending_rows_are_hidden_and_flushed_before_completion(self):
        release = asyncio.Event()
        other_started = asyncio.Event()

        async def handler(request):
            if request.url.host == "wire.example":
                return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": [
                    {"id": "w1", "title": "Wire title", "url": "https://news.example/pending",
                     "content_text": "Wire body"}]})
            other_started.set()
            await release.wait()
            return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": [
                {"id": "o1", "title": "Other title", "url": "https://news.example/other",
                 "content_text": "Other body"}]})

        run = await self.create_workflow(self.ah, source_ids=("wire", "other"))
        task = asyncio.create_task(execute_run(
            run, session_factory=self.sessions, transport=httpx.MockTransport(handler)))
        try:
            await asyncio.wait_for(other_started.wait(), timeout=5)
            await asyncio.sleep(3.15)
            async with self.sessions() as session:
                pending = (await session.execute(select(collection_observations).where(
                    collection_observations.c.run_id == run))).mappings().all()
                pending_news = (await session.execute(select(news_items).where(
                    news_items.c.owner_id == self.aid,
                    news_items.c.filter_status == "pending"))).scalars().all()
            self.assertEqual(len(pending), 1)
            self.assertEqual(pending[0]["filter_status"], "pending")
            self.assertEqual(len(pending_news), 1)
            self.assertEqual((await self.client.get("/api/news", headers=self.ah)).json()["total"], 0)
        finally:
            release.set()
            await task
        row = await require_run(self.sessions, run, owner_id=self.aid)
        self.assertEqual(row["status"], "success")
        async with self.sessions() as session:
            observations = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run).order_by(
                    collection_observations.c.position))).mappings().all()
        self.assertEqual([o["position"] for o in observations], [1, 2])
        self.assertEqual({o["filter_status"] for o in observations}, {"kept"})

    async def test_positions_follow_configured_source_order_when_sources_finish_out_of_order(self):
        other_done = asyncio.Event()

        async def handler(request):
            if request.url.host == "wire.example":
                await other_done.wait()
                item = {"id": "w", "title": "Wire slow", "url": "https://news.example/slow-wire",
                        "content_text": "Wire body"}
            else:
                other_done.set()
                item = {"id": "o", "title": "Other fast", "url": "https://news.example/fast-other",
                        "content_text": "Other body"}
            return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": [item]})

        run = await self.create_workflow(self.ah, source_ids=("wire", "other"), handler=handler)
        async with self.sessions() as session:
            observations = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run).order_by(
                    collection_observations.c.position))).mappings().all()
        self.assertEqual([(o["position"], o["source_id"]) for o in observations],
                         [(1, "wire"), (2, "other")])
        self.assertEqual(
            [o["news_item_id"] for o in observations],
            [item_identity(NewsItem(channel="feed", source="wire", title="Wire slow",
                                    url="https://news.example/slow-wire"), self.aid),
             item_identity(NewsItem(channel="feed", source="other", title="Other fast",
                                    url="https://news.example/fast-other"), self.aid)],
        )

    async def test_crash_after_pending_batches_resumes_without_duplicate_observations(self):
        items = [{"id": str(i), "title": f"Crash {i}",
                  "url": f"https://news.example/crash/{i}?utm_source=x",
                  "content_text": f"Body {i}"} for i in range(100)]
        def handler_(request):
            return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": items})

        run = await self.create_workflow(self.ah, handler=None)
        async def boom(*args, **kwargs):
            raise RuntimeError("simulated worker crash after pending batches")

        with patch("src.service.extraction_service.enrich_news", boom):
            await execute_run(run, session_factory=self.sessions, transport=httpx.MockTransport(handler_))
        row = await require_run(self.sessions, run, owner_id=self.aid)
        self.assertEqual(row["status"], "failed")
        async with self.sessions() as session:
            before = (await session.execute(select(collection_observations.c.position,
                                                   collection_observations.c.news_item_id,
                                                   collection_observations.c.filter_status).where(
                collection_observations.c.run_id == run))).mappings().all()
        self.assertEqual(len(before), 100)
        self.assertEqual({entry["filter_status"] for entry in before}, {"pending"})
        self.assertEqual((await self.client.get("/api/news", headers=self.ah)).json()["total"], 0)

        resumed = await self.client.post(f"/api/runs/{run}/resume", headers=self.ah)
        self.assertEqual(resumed.status_code, 202, resumed.text)
        await execute_run(run, session_factory=self.sessions, transport=httpx.MockTransport(handler_))
        row = await require_run(self.sessions, run, owner_id=self.aid)
        self.assertEqual(row["status"], "success")
        async with self.sessions() as session:
            after = (await session.execute(select(collection_observations.c.position,
                                                  collection_observations.c.news_item_id,
                                                  collection_observations.c.filter_status).where(
                collection_observations.c.run_id == run).order_by(collection_observations.c.position))).mappings().all()
            news_count = (await session.execute(select(func.count()).select_from(news_items).where(
                news_items.c.owner_id == self.aid))).scalar_one()
        self.assertEqual(len(after), 100)
        self.assertEqual({entry["filter_status"] for entry in after}, {"kept"})
        self.assertEqual({entry["position"]: entry["news_item_id"] for entry in before},
                         {entry["position"]: entry["news_item_id"] for entry in after})
        self.assertEqual(news_count, 100)

    async def test_crash_before_any_pending_batch_resumes_and_writes_once(self):
        items = [{"id": str(i), "title": f"PreFail {i}", "url": f"https://news.example/fail/{i}",
                  "content_text": f"Body {i}"} for i in range(3)]

        def handler(request):
            return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": items})

        async def unavailable(*args, **kwargs):
            raise RuntimeError("database temporarily unavailable")

        run = await self.create_workflow(self.ah)
        with patch("src.db.batch_writer.save_pending_batch", unavailable):
            await execute_run(run, session_factory=self.sessions, transport=httpx.MockTransport(handler))
        row = await require_run(self.sessions, run, owner_id=self.aid)
        self.assertEqual(row["status"], "failed")
        async with self.sessions() as session:
            self.assertEqual((await session.execute(select(func.count()).select_from(collection_observations).where(
                collection_observations.c.run_id == run))).scalar_one(), 0)
        resumed = await self.client.post(f"/api/runs/{run}/resume", headers=self.ah)
        self.assertEqual(resumed.status_code, 202, resumed.text)
        await execute_run(run, session_factory=self.sessions, transport=httpx.MockTransport(handler))
        row = await require_run(self.sessions, run, owner_id=self.aid)
        self.assertEqual(row["status"], "success")
        async with self.sessions() as session:
            observations = (await session.execute(select(collection_observations).where(
                collection_observations.c.run_id == run).order_by(collection_observations.c.position))).mappings().all()
        self.assertEqual([o["position"] for o in observations], [1, 2, 3])
        self.assertEqual({o["filter_status"] for o in observations}, {"kept"})


class IdentityMigrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.schema = "test_identity_migration_" + uuid4().hex
        url = DatabaseSettings().sqlalchemy_url()
        self.admin = create_async_engine(url)
        async with self.admin.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{self.schema}"'))
        self.engine = create_async_engine(url, connect_args={"options": f"-csearch_path={self.schema}"})

    async def asyncTearDown(self):
        await self.engine.dispose()
        async with self.admin.begin() as connection:
            await connection.execute(text(f'DROP SCHEMA "{self.schema}" CASCADE'))
        await self.admin.dispose()

    async def test_migration_merges_duplicates_updates_foreign_keys_and_json_references(self):
        owner = uuid4()
        old_user_id = uuid5(NAMESPACE_URL, "title-a")
        old_dup_id = uuid5(NAMESPACE_URL, "title-b")
        old_system_id = uuid5(NAMESPACE_URL, "system")
        run = uuid4()
        event_id = uuid4()

        def migrate_upgrade(connection):
            config = Config(str(ROOT / "alembic.ini"))
            config.attributes["connection"] = connection
            command.upgrade(config, "20261215_23")
            connection.execute(text(
                "INSERT INTO users(id,username,password_hash,created_at) VALUES(:id,'mig','h',now())"), {"id": owner})
            connection.execute(text(
                "INSERT INTO processing_runs(id,owner_id,status,execution_version,lease_expires_at,"
                "started_at,finished_at,collected_at,config_snapshot,summary,source_results,source_failures) "
                "VALUES(:id,:o,'success',1,now(),now(),now(),now(),'{}'::jsonb,CAST(:s AS jsonb),'[]','[]')"),
                {"id": run, "o": owner, "s": json.dumps({"report_ids": [str(old_user_id), str(old_dup_id)]})})

            def insert_news(item_id, title, url, owner_id):
                connection.execute(text(
                    "INSERT INTO news_items(id,owner_id,title,url,channel,source_id,source_excerpt,content,"
                    "version_summary,filter_status,filter_reason,tags,last_run_id,first_seen_at,last_seen_at) "
                    "VALUES(:id,:o,:title,:url,'feed','wire','','body','','kept','ok','[]'::jsonb,:run,now(),now())"),
                    {"id": item_id, "o": owner_id, "title": title, "url": url, "run": run})

            insert_news(old_user_id, "Title A", "https://Example.com/a?utm_source=x#frag", owner)
            insert_news(old_dup_id, "Title B", "https://example.com/a", owner)
            insert_news(old_system_id, "System A", "https://example.com/a?fbclid=1", None)
            for position, news_id in ((1, old_user_id), (2, old_dup_id)):
                connection.execute(text(
                    "INSERT INTO collection_observations(run_id,position,news_item_id,channel,source_id,"
                    "filter_status,filter_reason,tags) VALUES(:r,:p,:n,'feed','wire','kept','ok','[]'::jsonb)"),
                    {"r": run, "p": position, "n": news_id})
            connection.execute(text(
                "INSERT INTO events(id,owner_id,seed_news_id,title,settings,created_at,updated_at) "
                "VALUES(:id,:o,:seed,'ev','{}'::jsonb,now(),now())"),
                {"id": event_id, "o": owner, "seed": old_dup_id})
            connection.execute(text(
                "INSERT INTO event_news(event_id,news_item_id,fingerprint,run_id,analyzed_at,evidence,decision) "
                "VALUES(:e,:n,'fp',:r,now(),CAST(:ev AS jsonb),'{}'::jsonb)"),
                {"e": event_id, "n": old_dup_id, "r": run, "ev": json.dumps({"news_item_id": str(old_dup_id)})})
            command.upgrade(config, "head")
            rows = connection.execute(text(
                "SELECT id, owner_id, normalized_url, title, first_seen_at, last_seen_at FROM news_items")).mappings().all()
            self.assertEqual(len(rows), 2)
            user_row = next(row for row in rows if row["owner_id"] == owner)
            system_row = next(row for row in rows if row["owner_id"] is None)
            expected_user = uuid5(owner, "https://example.com/a")
            expected_system = uuid5(NAMESPACE_URL, "https://example.com/a")
            self.assertEqual(user_row["id"], expected_user)
            self.assertEqual(system_row["id"], expected_system)
            self.assertEqual(user_row["normalized_url"], "https://example.com/a")
            observations = connection.execute(text(
                "SELECT position, news_item_id FROM collection_observations ORDER BY position")).all()
            self.assertEqual([row[0] for row in observations], [1, 2])
            self.assertEqual({row[1] for row in observations}, {expected_user})
            self.assertEqual(connection.execute(text("SELECT seed_news_id FROM events")).scalar_one(), expected_user)
            event_news = connection.execute(text("SELECT news_item_id, evidence FROM event_news")).all()
            self.assertEqual(event_news[0][0], expected_user)
            self.assertEqual(event_news[0][1]["news_item_id"], str(expected_user))
            summary = connection.execute(text("SELECT summary FROM processing_runs")).scalar_one()
            self.assertEqual(summary["report_ids"], [str(expected_user), str(expected_user)])
            indexes = connection.execute(text(
                "SELECT indexname FROM pg_indexes WHERE schemaname=current_schema() "
                "AND tablename='news_items' AND indexdef ILIKE '%UNIQUE%'")).scalars().all()
            self.assertIn("uq_news_items_owner_normalized_url", indexes)
            self.assertIn("uq_news_items_system_normalized_url", indexes)
            with self.assertRaises(Exception):
                with connection.begin_nested():
                    insert_news(uuid4(), "Duplicate", "https://example.com/a?utm_source=z", owner)
            command.downgrade(config, "20261215_23")
            self.assertFalse(connection.execute(text(
                "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() "
                "AND table_name='news_items' AND column_name='normalized_url')")).scalar_one())
            command.upgrade(config, "head")
            self.assertEqual(connection.execute(text("SELECT count(*) FROM news_items")).scalar_one(), 2)

        async with self.engine.begin() as connection:
            await connection.run_sync(migrate_upgrade)


if __name__ == "__main__":
    unittest.main()
