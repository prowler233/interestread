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
from src.news.batch_writer import NewsBatchWriter
from src.db.database import ExecutionLost, now
from src.db.tables import collection_observations, metadata, news_items, processing_runs
from src.sources.collect import OpenCliAuthError, collect_result
from src.news.identity import item_identity
from src.news.models import NewsItem
from src.news.identity import normalize_url
from src.contracts.schemas import RunCreate, UserPreferencesBody, VerifyCode
from src.accounts import recovery as recovery_service
from src.accounts.auth import InvalidSession
from src.workflow.pipeline import prepare_run
from src.tasks.runs import begin_run, require_run, submit_run
from src.runtime.worker import execute_run
from tests.accounts.test_accounts import AccountDatabaseFixture


ROOT = Path(__file__).resolve().parents[2]


class ImprovementUnitTests(unittest.IsolatedAsyncioTestCase):
    def test_five_digit_codes_allow_leading_zero_and_strict_validation(self):
        with patch("src.accounts.recovery.secrets.randbelow", return_value=3821):
            self.assertEqual(recovery_service.generate_code(), "03821")
        with patch("src.accounts.recovery.secrets.randbelow", return_value=0):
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
            patch("src.notifications.mail.smtplib.SMTP_SSL") as smtp,
            patch("src.notifications.mail.ssl.create_default_context"),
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
        source = (ROOT / "frontend/src/features/workflow/WorkflowSettings.vue").read_text(encoding="utf-8")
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
        sources = (ROOT / "frontend/src/features/sources/Sources.vue").read_text(encoding="utf-8")
        self.assertIn("@media (max-width: 680px)", sources)
        self.assertIn("flex-wrap: wrap", sources)
        self.assertIn("source-bar", sources)
        bulk = (ROOT / "frontend/src/shared/BulkSelect.vue").read_text(encoding="utf-8")
        self.assertIn("bulk-select", bulk)
        self.assertIn('class="soft bulk-select"', bulk)

    def test_diagnostics_do_not_misclassify_normal_exclusions_as_failures(self):
        from src.workflow.pipeline import build_diagnostics
        from src.sources.collect import CollectionResult, CollectionSourceResult
        from src.workflow.filter import FilterOutcome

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
            [], {"enrich_failed_count": 0}, {"kept": 0, "excluded": 1, "failed": 0}, 10,
        )
        self.assertEqual(diag["failure_count"], 0)
        self.assertEqual(diag["funnel"]["keyword"]["excluded"], 1)
        self.assertEqual(diag["funnel"]["sources"]["empty"], 1)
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
        self.assertEqual(statuses, ["kept"])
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
        self.assertEqual(set(statuses), {"kept"})
        self.assertEqual(writer.written_items, 103)

    async def test_write_failure_retries_and_lost_lease_does_not_commit(self):
        run, version = await self.new_run()
        original = __import__("src.news.batch_writer", fromlist=["save_kept_batch"]).save_kept_batch
        calls = 0

        async def flaky(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("temporary database failure")
            return await original(*args, **kwargs)

        writer = NewsBatchWriter(self.sessions, run, version, batch_size=1, flush_interval=60,
                                 retries=2, retry_delay=0.01)
        with patch("src.news.batch_writer.save_kept_batch", flaky):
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
        self.enterContext(patch("src.workflow.pipeline.CrawlSettings.load", return_value=self.crawl))

    async def create_workflow(self, headers, *, source_ids=("wire",), **extra):
        body = {
            "task_type": "workflow", "source_ids": list(source_ids),
            "keyword": {"include": [], "exclude": []},
        }
        body.update(extra)
        response = await self.client.post("/api/runs", headers=headers, json=body)
        self.assertEqual(response.status_code, 202, response.text)
        return UUID(response.json()["run_id"])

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
        self.assertNotIn("threshold", snapshot["filter"]["keyword"])
        self.assertEqual(snapshot["filter"]["keyword_min_score"], 0.72)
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
        self.assertNotIn("threshold", row["config_snapshot"]["filter"]["keyword"])
        self.assertEqual(row["config_snapshot"]["filter"]["keyword_min_score"], 0.72)
        self.assertEqual(row["config_snapshot"]["filter"]["keyword"]["exclude"], ["广告"])
        self.assertEqual(row["config_snapshot"]["filter"]["keyword"]["name"], "Topic Two")
        for bad in (0, 5001):
            response = await self.client.post("/api/runs", headers=self.ah, json={
                "task_type": "workflow", "max_items": bad,
            })
            self.assertEqual(response.status_code, 422)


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
