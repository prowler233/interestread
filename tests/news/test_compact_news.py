"""仅验证本次精简涉及的字段保留、正文缓存和旧库迁移。"""
import json
import os
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch
from uuid import uuid4

from alembic import command
from alembic.config import Config
from redis import Redis, RedisError
from sqlalchemy import MetaData, Table, create_engine, insert, inspect, select, text

from src.tasks.settings import QueueSettings
from src.db.settings import DatabaseSettings
from src.analysis.store import AnalysisStore
from src.analysis.candidate_cache import CandidateCache, PayloadCache
from src.db.database import now
from src.news.storage import source_details
from src.news.persistence import save_collected_news
from src.db.tables import news_items, processing_runs
from src.news.identity import item_identity
from src.workflow.filter import FilterOutcome
from src.news.models import NewsItem
from src.analysis.tools.news_tools import NewsTools
from tests.accounts.test_accounts import AccountDatabaseFixture


def item(**updates):
    return NewsItem(channel="feed", source="wire", title="电池召回", url="https://example.org/news",
                    content="可供分析的完整正文，不进入数据库。", author="作者", rank=0,
                    source_updated_at=now(), version_summary="第二版", **updates)


def clear_cache(namespace):
    client = Redis.from_url(QueueSettings().redis_url.get_secret_value())
    try:
        keys = list(client.scan_iter(f"{namespace}:*"))
        if keys:
            client.delete(*keys)
    finally:
        client.close()


class CompactNewsUnitTests(TestCase):
    def test_sparse_details_keep_zero_dates_and_version(self):
        value = item()
        details = source_details(value)
        restored = NewsItem.model_validate({"channel": value.channel, "source": value.source,
            "title": value.title, "url": value.url, "source_details": details})
        self.assertEqual(restored.rank, 0)
        self.assertEqual(restored.source_updated_at, value.source_updated_at)
        self.assertEqual(restored.version_summary, value.version_summary)
        self.assertNotIn("source_item_id", details)


class CompactNewsDatabaseTests(AccountDatabaseFixture):
    async def test_write_preserves_metadata_and_session_body_is_cached(self):
        from datetime import timedelta
        run_id = uuid4()
        stamp = now()
        async with self.sessions.begin() as session:
            await session.execute(insert(processing_runs).values(id=run_id, status="running",
                owner_id=None, execution_version=1, started_at=stamp,
                lease_expires_at=stamp + timedelta(minutes=5), config_snapshot={}, summary={}))
        original = item()
        try:
            async with self.sessions.begin() as session:
                await save_collected_news(session, run_id, stamp, [original], [original],
                                          [FilterOutcome(index=0, status="kept", reason="相关")])
            async with self.sessions() as session:
                row = (await session.execute(select(news_items))).mappings().one()
            self.assertNotIn("content", row)
            self.assertNotIn("content_length", row)
            self.assertEqual(row["source_details"]["rank"], 0)
            # 新观察没有作者/版本时继续保留已有非空资料。
            update = original.model_copy(update={"content": "", "author": None,
                "version_summary": "", "source_updated_at": None, "rank": None,
                "observed_at": stamp + timedelta(seconds=1)})
            async with self.sessions.begin() as session:
                await save_collected_news(session, run_id, stamp, [update], [update],
                                          [FilterOutcome(index=0, status="kept", reason="仍相关")])
            async with self.sessions() as session:
                row = (await session.execute(select(news_items))).mappings().one()
            self.assertEqual(row["source_details"]["author"], "作者")
            self.assertEqual(row["source_details"]["version_summary"], "第二版")
            self.assertNotIn("rank", row["source_details"])
            from src.news.library import search_news_ranked
            result = await search_news_ranked(self.sessions, query="不进入数据库", search_field="content", owner_id=None)
            self.assertEqual(result["total"], 1)
            self.assertEqual(result["items"][0]["content"], original.content)
            store = AnalysisStore(self.sessions, run_id, 1, {"question": "召回情况", "limits": {
                "deadline_seconds": 300, "trace_retention_days": 1}})
            await store.open()
            await store.retain_candidate_evidence([original])
            saved = (await store.state())["evidence"][str(item_identity(original))]["snapshot"]
            self.assertNotIn("content", saved)
            self.assertIn("cache_key", saved)
            cached = await NewsTools(self.sessions, store).candidate_items()
            self.assertEqual(cached[str(item_identity(original))].content, original.content)
            reference = await PayloadCache(run_id).save("device", {"ok": True, "data": [original.model_dump(mode="json")]})
            self.assertNotIn(original.content, json.dumps(reference))
            self.assertEqual((await PayloadCache.resolve(reference))["data"][0]["content"], original.content)
        finally:
            clear_cache(self.schema)


class CompactNewsBaselineTests(TestCase):
    def test_mysql_baseline_has_compact_columns_without_legacy_body_columns(self):
        from src.db.initialization import initialize_database
        schema = "test_compact_baseline_" + uuid4().hex
        admin = create_engine(DatabaseSettings().sqlalchemy_url().set(database=None), isolation_level="AUTOCOMMIT")
        with admin.begin() as db:
            db.execute(text(f'CREATE DATABASE `{schema}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs'))
        engine = create_engine(DatabaseSettings().sqlalchemy_url().set(database=schema))
        try:
            initialize_database(engine.url)
            news_columns = {column["name"] for column in inspect(engine).get_columns("news_items")}
            self.assertIn("source_details", news_columns)
            self.assertNotIn("content", news_columns)
            observation_columns = {column["name"] for column in inspect(engine).get_columns("collection_observations")}
            self.assertIn("source_details", observation_columns)
            self.assertNotIn("content", observation_columns)
        finally:
            engine.dispose()
            with admin.begin() as db:
                db.execute(text(f'DROP DATABASE `{schema}`'))
            admin.dispose()
