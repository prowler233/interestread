"""测试在隔离的 PostgreSQL 数据库模式中运行，避免修改应用业务表。"""
import asyncio
import json
import unittest
from datetime import UTC, datetime, timedelta
from uuid import uuid4
from unittest.mock import patch
import httpx
from sqlalchemy import select, text, func, update
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from config.connect_settings import DatabaseSettings
from config.crawl_settings import CrawlSettings, RAJSettings, RAJSource, NewsNowSettings, PlatformSettings
from config.filter_settings import FilterSettings, KeywordSettings
from src.db.tables import (
    metadata,
    events,
    event_news,
    processing_runs,
    task_outbox,
    news_items,
    collection_observations,
)
from src.db.database import guard, ExecutionLost, now
from src.db.save_run_results import save_collected_news
from src.news.parse import NewsItem
from src.news.enrich import item_identity
from src.news.filter import FilterOutcome
from src.schemas import EventCreate
from src.service.run_service import submit_run, begin_run, cancel_run, resume_run
from src.service.event_service import create_event, refresh_event, update_event, event_detail
from src.events.extract_event import Identity, Decision, Claim, extract_event
from src.events.match_event import match_event
from src.events.detect_diffusion import canonical_url
from src.worker import execute_run, dispatch_one


IDENTITY = Identity(subject="Nova", action="battery recall",
    anchors=["Nova", "battery recall"], description="Nova battery recall of model X",
    excluded_anchors=["model Y"])


class FixtureAI:
    def __init__(self):
        self.calls = 0

    async def complete(self, payload, output, **kwargs):
        self.calls += 1
        if output is Identity:
            return IDENTITY
        article = payload["article"]
        body = article["content"]
        related = "battery recall" in body and "model Y" not in body
        facts = []
        for key, quote in [("recall", "Nova battery recall begins"),
                           ("response", "Nova offers free replacement")]:
            if related and quote in body:
                facts.append(Claim(key=key, summary=quote, quote=quote))
        themes = [Claim(key=k, summary=k, quote=k) for k in ("fire risk", "repair costs")
                  if related and k in body]
        return Decision(related=related, relation=("development" if facts else "discussion") if related else "unrelated",
            reason="fixture evidence judgment", facts=facts, themes=themes)


class EventUnitTests(unittest.IsolatedAsyncioTestCase):
    async def test_fixed_anchor_no_chain(self):
        base = {"title": "Nova battery recall", "source_excerpt": "", "content": "Nova unrelated launch"}
        self.assertTrue((await match_event(IDENTITY, base)).related)
        base["title"] = "Nova launch"
        self.assertFalse((await match_event(IDENTITY, base)).related)
        base["content"] = "Nova battery recall model Y"
        self.assertFalse((await match_event(IDENTITY, base)).related)

    async def test_fabricated_quote_rejected(self):
        class Bad:
            async def complete(self, *a, **kw):
                return Decision(related=True, relation="development", reason="bad fixture",
                    facts=[Claim(key="wrong", summary="invented fact", quote="not in input")])
        with self.assertRaises(ValueError):
            await match_event(IDENTITY, {"title": "Nova", "source_excerpt": "", "content": ""}, Bad())

    def test_urls_conservative(self):
        self.assertIsNone(canonical_url("javascript:alert(1)"))
        self.assertIsNone(canonical_url("https://user:secret@example.com/"))
        self.assertNotEqual(canonical_url("https://x/a?id=1"), canonical_url("https://x/a?id=2"))


class EventPostgresTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.schema = "test_events_" + uuid4().hex
        url = DatabaseSettings().sqlalchemy_url()
        self.admin = create_async_engine(url)
        async with self.admin.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{self.schema}"'))
        self.engine = create_async_engine(url, connect_args={"options": f"-csearch_path={self.schema}"})
        self.sessions = async_sessionmaker(self.engine)
        async with self.engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        self.ai = FixtureAI()

    async def asyncTearDown(self):
        await self.engine.dispose()
        async with self.admin.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA "{self.schema}" CASCADE'))
        await self.admin.dispose()

    async def collect(self, round_number, specs, failed=()):
        run_id = await submit_run(self.sessions, {"fixture": round_number})
        version, _ = await begin_run(self.sessions, run_id, {})
        stamp = datetime(2026, 11, 20, tzinfo=UTC) + timedelta(days=round_number-1)
        items = [NewsItem(channel="feed", source=s, title=title, url=url, content=body,
                          observed_at=stamp, published_at=datetime(2026, 11, 20, tzinfo=UTC)) for s, title, url, body in specs]
        outcomes = [FilterOutcome(index=i, status="excluded" if "discussion" in item.title else "kept",
                                  reason="original interest decision") for i, item in enumerate(items)]
        async with self.sessions.begin() as session:
            await guard(session, run_id, version)
            await save_collected_news(session, run_id, stamp,
                [item for item, outcome in zip(items, outcomes) if outcome.status == "kept"], items, outcomes)
            sources = set(s[0] for s in specs)
            await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                status="partial" if failed else "success", collected_at=stamp, finished_at=stamp,
                source_results=[{"source_id": s, "status": "success"} for s in sources],
                source_failures=[{"source_id": s} for s in failed]))
        return items

    async def refresh(self, event_id):
        run_id = await refresh_event(self.sessions, event_id)
        await execute_run(run_id, session_factory=self.sessions, ai_client=self.ai)
        return await event_detail(self.sessions, event_id)

    async def test_retention_protects_event_and_report_evidence(self):
        from src.service.news_service import cleanup_expired_news, list_news
        from config.api_settings import RetentionSettings
        items = await self.collect(1, [("wire", "Nova battery recall begins", "https://news.example/" + str(i),
                                      "Nova battery recall begins") for i in range(2)])
        event_id, run = await create_event(self.sessions, EventCreate(news_item_id=item_identity(items[0]),
                                            mode="rules", identity=IDENTITY))
        await execute_run(run, session_factory=self.sessions)
        others = await self.collect(2, [("wire", "Other", "https://other.example/" + str(i), "Body")
                                        for i in range(3)])
        async with self.sessions.begin() as session:
            await session.execute(update(news_items).values(last_seen_at=now()-timedelta(days=95)))
            await session.execute(update(news_items).where(news_items.c.id == item_identity(others[2]))
                                  .values(last_seen_at=now()-timedelta(days=45)))
            await session.execute(update(processing_runs).where(processing_runs.c.id == run)
                .values(summary={"sources": [{"news_item_id": str(item_identity(others[1]))}]}))
        page = await list_news(self.sessions, status=None, source_id=None, q=None, limit=10, offset=0, bucket="archived")
        self.assertEqual(page["total"], 1)
        self.assertEqual(await cleanup_expired_news(self.sessions, RetentionSettings(cleanup_enabled=False)), 0)
        self.assertEqual(await cleanup_expired_news(self.sessions), 1)
        self.assertEqual(await cleanup_expired_news(self.sessions), 0)
        async with self.sessions() as session:
            cleaned = list(await session.scalars(select(news_items.c.id).where(news_items.c.purged_at.is_not(None))))
            self.assertEqual(cleaned, [item_identity(others[0])])
            self.assertEqual(await session.scalar(select(func.count()).select_from(collection_observations)), 5)

    async def test_three_rounds(self):
        seed = ("wire", "Nova battery recall begins", "https://wire.example/nova",
                "Nova battery recall begins. fire risk")
        forum1 = ("forum", "Nova battery recall discussion", "https://forum.example/1",
                  "Nova battery recall discussion fire risk")
        unrelated = ("dev", "Nova battery recall model Y", "https://dev.example/other",
                     "Nova battery recall model Y fire risk")
        items = await self.collect(1, [seed, forum1, unrelated])
        body = EventCreate(news_item_id=item_identity(items[0]), expected_sources=["wire", "forum", "dev", "missing"])
        event_id, run_id = await create_event(self.sessions, body, ai_settings=__import__("src.ai_client", fromlist=["AISettings"]).AISettings())
        await execute_run(run_id, session_factory=self.sessions, ai_client=self.ai)
        first = await event_detail(self.sessions, event_id)
        self.assertEqual(len(first["timeline"]), 1)
        self.assertEqual(first["diffusion_evidence"], [])
        self.assertEqual(first["cross_community_appearance"]["sources"], ["forum", "wire"])
        second_forum = ("forum", "Nova battery recall repair discussion", "https://forum.example/2",
                        "Nova battery recall repair costs https://wire.example/nova")
        await self.collect(2, [seed, forum1, second_forum], failed=["dev"])
        second = await self.refresh(event_id)
        self.assertTrue(any(e["kind"] == "direct_link" for e in second["diffusion_evidence"]))
        self.assertEqual(next(s for s in second["coverage"] if s["source_id"] == "dev")["status"], "failed")
        self.assertEqual(next(s for s in second["coverage"] if s["source_id"] == "missing")["status"], "uncovered")
        dev = ("dev", "Nova battery recall technical discussion", "https://dev.example/1",
               "Nova battery recall repair costs https://forum.example/2 https://origin.example/report")
        response = ("wire", "Nova battery recall response", "https://wire.example/response",
                    "Nova battery recall. Nova offers free replacement https://origin.example/report")
        await self.collect(3, [seed, forum1, second_forum, dev, response])
        third = await self.refresh(event_id)
        self.assertEqual(len(third["timeline"]), 2)
        self.assertTrue(any(e["kind"] == "shared_link" for e in third["diffusion_evidence"]))
        self.assertTrue(any(c["theme"] == "repair costs" for c in third["theme_continuities"]))
        self.assertTrue(any("repair costs" in c["new_themes"] and c["source_id"] == "forum" for c in third["communities"]))
        before = self.ai.calls
        repeated = await self.refresh(event_id)
        self.assertEqual(before, self.ai.calls)
        for k in ("timeline", "communities", "diffusion_evidence", "theme_continuities"):
            self.assertEqual(third[k], repeated[k])
        async with self.sessions() as session:
            count = (await session.execute(select(func.count()).select_from(event_news))).scalar_one()
            self.assertEqual(count, 6)  # 五条相关资讯身份，另有一条被排除的 model Y 资讯。
            status = (await session.execute(select(news_items.c.filter_status).where(
                news_items.c.id == item_identity(items[1])))).scalar_one()
            self.assertEqual(status, "excluded")
        print("THREE_ROUNDS " + json.dumps({k: third[k] for k in (
            "timeline", "communities", "coverage", "theme_continuities", "diffusion_evidence")}, ensure_ascii=False, default=str))

    async def test_budget_resume_cancel_and_fence(self):
        items = await self.collect(1, [
            ("wire", "Nova battery recall", "https://wire.example/1", "Nova battery recall fire risk"),
            ("forum", "Nova battery recall discussion", "https://forum.example/1", "Nova battery recall repair costs")])
        event_id, run_id = await create_event(self.sessions, EventCreate(news_item_id=item_identity(items[0]),
            mode="rules", identity=IDENTITY, max_candidates=1))
        await execute_run(run_id, session_factory=self.sessions)
        async with self.sessions() as s:
            status = (await s.execute(select(processing_runs.c.status).where(processing_runs.c.id == run_id))).scalar_one()
        self.assertEqual(status, "failed")
        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
        await execute_run(run_id, session_factory=self.sessions)
        async with self.sessions() as s:
            status = (await s.execute(select(processing_runs.c.status).where(processing_runs.c.id == run_id))).scalar_one()
        self.assertEqual(status, "success")
        another = await refresh_event(self.sessions, event_id)
        version, _ = await begin_run(self.sessions, another, {})
        await cancel_run(self.sessions, another)
        async with self.sessions.begin() as s:
            with self.assertRaises(ExecutionLost):
                await guard(s, another, version)
        await execute_run(another, session_factory=self.sessions)
        async with self.sessions() as s:
            self.assertEqual((await s.execute(select(processing_runs.c.status).where(
                processing_runs.c.id == another))).scalar_one(), "cancelled")

    async def test_existing_pipeline_and_outbox(self):
        from src.service.extraction_service import run_pipeline
        crawl = CrawlSettings(newsnow=NewsNowSettings(enabled=False), platforms=PlatformSettings(enabled=False),
            RAJ=RAJSettings(feeds=[RAJSource(id="wire", name="Wire", url="https://wire.example/feed")]), interval=0)
        settings = FilterSettings(keyword=KeywordSettings(include=["Nova"]))
        transport = httpx.MockTransport(lambda r: httpx.Response(200, json={
            "version": "https://jsonfeed.org/version/1", "items": [
                {"id": "1", "title": "Nova update", "url": "https://wire.example/1"},
                {"id": "2", "title": "Other update", "url": "https://wire.example/2"}]}))
        result = await run_pipeline(crawl, settings, session_factory=self.sessions, transport=transport)
        self.assertEqual(result.status, "success")
        self.assertEqual(result.summary["filter"]["excluded"], 1)
        async with self.sessions() as s:
            self.assertEqual((await s.execute(select(func.count()).select_from(collection_observations))).scalar_one(), 2)
        task = await submit_run(self.sessions, {"fixture": "outbox"})
        sent = []
        async def publish(run_id):
            sent.append(run_id)
        self.assertTrue(await dispatch_one(self.sessions, publish))
        self.assertIn(task, sent)


if __name__ == "__main__":
    unittest.main()
