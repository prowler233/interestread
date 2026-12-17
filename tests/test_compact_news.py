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

from config.api_settings import QueueSettings
from config.connect_settings import DatabaseSettings
from src.db.analysis_store import AnalysisStore
from src.db.candidate_cache import CandidateCache, PayloadCache
from src.db.database import now
from src.db.news_data import source_details
from src.db.save_run_results import save_collected_news
from src.db.tables import news_items, processing_runs
from src.news.enrich import item_identity
from src.news.filter import FilterOutcome
from src.news.parse import NewsItem
from src.tools.news_tools import NewsTools
from test_accounts import AccountDatabaseFixture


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
            from src.service.news_service import search_news_ranked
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


class CompactNewsMigrationTests(TestCase):
    def test_old_columns_move_without_losing_metadata_or_body(self):
        schema = "test_compact_" + uuid4().hex
        engine = create_engine(DatabaseSettings().sqlalchemy_url(), hide_parameters=True)
        root = Path(__file__).resolve().parents[1]
        client = Redis.from_url(QueueSettings().redis_url.get_secret_value())
        try:
            with engine.begin() as db:
                db.execute(text(f'CREATE SCHEMA "{schema}"'))
                db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                config = Config(str(root / "alembic.ini"))
                config.attributes["connection"] = db
                command.upgrade(config, "20261216_28")
                meta = MetaData()
                runs = Table("processing_runs", meta, autoload_with=db)
                news = Table("news_items", meta, autoload_with=db)
                sessions = Table("analysis_sessions", meta, autoload_with=db)
                observations = Table("collection_observations", meta, autoload_with=db)
                events = Table("events", meta, autoload_with=db)
                event_news = Table("event_news", meta, autoload_with=db)
                run_id, session_id = uuid4(), uuid4()
                original = item()
                stamp = now()
                db.execute(insert(runs).values(id=run_id, status="success", execution_version=1,
                    lease_expires_at=stamp, started_at=stamp, config_snapshot={}, summary={}))
                db.execute(insert(news).values(id=item_identity(original), title=original.title,
                    url=str(original.url), normalized_url=str(original.url), channel="feed", source_id="wire",
                    source_excerpt="原摘要", content=original.content, author="作者", rank=0,
                    source_updated_at=original.source_updated_at, version_summary="第二版", filter_status="kept",
                    filter_reason="相关", tags=["召回"], last_run_id=run_id, first_seen_at=stamp, last_seen_at=stamp))
                db.execute(insert(sessions).values(id=session_id, run_id=run_id, status="success",
                    next_turn=1, resume_count=0, no_progress=0, started_at=stamp, deadline_at=stamp, expires_at=stamp,
                    context_summary="", evidence={str(item_identity(original)): {"snapshot": original.model_dump(mode="json")}}, usage={}))
                db.execute(insert(observations).values(run_id=run_id, position=1,
                    news_item_id=item_identity(original), channel="feed", source_id="wire", source_item_id="external",
                    rank=0, source_position=2, filter_status="kept", filter_reason="相关", tags=[]))
                event_id = uuid4()
                db.execute(insert(events).values(id=event_id, title="召回事件", settings={}, created_at=stamp, updated_at=stamp))
                db.execute(insert(event_news).values(event_id=event_id, news_item_id=item_identity(original),
                    fingerprint="fixture", run_id=run_id, analyzed_at=stamp,
                    evidence={"url": str(original.url), "source_excerpt": "", "content": "原文引用 https://example.org/source",
                              "sources": {"wire": None}}, decision={"facts": [{"quote": "原文引用"}]}))
            with patch.dict(os.environ, {"TASK_QUEUE_NAME": schema}), patch("src.db.news_archive.configured", return_value=None):
                # 缓存失败时旧正文和旧列仍在。
                with engine.begin() as db:
                    db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    config.attributes["connection"] = db
                    with patch("redis.Redis.set", side_effect=RedisError("unavailable")), self.assertRaises(RedisError):
                        command.upgrade(config, "head")
                    self.assertIn("content", {c["name"] for c in inspect(db).get_columns("news_items")})
                with engine.begin() as db:
                    db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    config.attributes["connection"] = db
                    command.upgrade(config, "head")
                    row = db.execute(text("SELECT * FROM news_items")).mappings().one()
                    self.assertNotIn("content", row)
                    self.assertEqual(row["source_details"]["author"], "作者")
                    self.assertEqual(row["source_details"]["rank"], 0)
                    self.assertEqual(row["source_details"]["version_summary"], "第二版")
                    self.assertEqual(row["source_excerpt"], "原摘要")
                    self.assertEqual(db.scalar(text("SELECT source_details FROM collection_observations")),
                                     {"source_item_id": "external", "rank": 0, "source_position": 2})
                    event = db.execute(text("SELECT evidence, decision FROM event_news")).mappings().one()
                    self.assertNotIn("content", event["evidence"])
                    self.assertEqual(event["evidence"]["links"], ["https://example.org/source"])
                    self.assertEqual(event["decision"]["facts"][0]["quote"], "原文引用")
                    evidence = db.scalar(text("SELECT evidence FROM analysis_sessions"))
                    snapshot = evidence[str(item_identity(original))]["snapshot"]
                    self.assertNotIn("content", snapshot)
                batch = json.loads(client.hget(f"{schema}:candidates:{session_id}", snapshot["cache_key"]))
                self.assertEqual(batch["items"][0]["content"], original.content)
                clear_cache(schema)
        finally:
            client.close()
            with engine.begin() as db:
                db.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            engine.dispose()
