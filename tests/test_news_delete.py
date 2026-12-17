"""验证资讯库删除的归属隔离、关联清理与事件保护。"""
from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import insert, select

from test_accounts import AccountDatabaseFixture
from src.db.database import now
from src.db.tables import (
    collection_observations, event_news, events, news_items, processing_runs,
)


class NewsDeleteTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.account = await self.register("alice")
        await self.register("bob")
        self.alice = self.headers(await self.login("alice"))
        self.bob = self.headers(await self.login("bob"))
        self.owner = UUID(self.account["id"])
        self.bob_id = UUID((await self.client.get("/api/me", headers=self.bob)).json()["id"])

    async def make_run(self, owner):
        run_id, stamp = uuid4(), now()
        async with self.sessions.begin() as session:
            await session.execute(insert(processing_runs).values(
                id=run_id, owner_id=owner, status="success", execution_version=1,
                lease_expires_at=stamp + timedelta(minutes=5), started_at=stamp,
                finished_at=stamp, config_snapshot={"execution": {
                    "task_type": "workflow", "resolved_mode": "workflow"}},
                summary={}))
        return run_id

    async def add_news(self, owner, run_id, suffix):
        news_id, stamp = uuid4(), now()
        async with self.sessions.begin() as session:
            await session.execute(insert(news_items).values(
                id=news_id, owner_id=owner, title="资讯" + suffix,
                url="https://example.org/" + suffix,
                normalized_url="https://example.org/" + suffix,
                channel="feed", source_id="wire", source_excerpt="", content="正文",
                filter_status="kept", filter_reason="", tags=[], last_run_id=run_id,
                first_seen_at=stamp, last_seen_at=stamp, version_summary=""))
            await session.execute(insert(collection_observations).values(
                run_id=run_id, position=1, observed_at=stamp, news_item_id=news_id,
                channel="feed", source_id="wire", filter_status="kept",
                filter_reason="", tags=[]))
        return news_id

    async def test_delete_own_news_cleans_observations_and_enforces_ownership(self):
        run = await self.make_run(self.owner)
        news = await self.add_news(self.owner, run, "a")
        bob_run = await self.make_run(self.bob_id)
        bob_news = await self.add_news(self.bob_id, bob_run, "b")
        denied = await self.client.delete(f"/api/news/{bob_news}", headers=self.alice)
        self.assertEqual(denied.status_code, 404)
        async with self.sessions() as session:
            self.assertIsNotNone(await session.scalar(select(news_items.c.id).where(
                news_items.c.id == bob_news)))
        deleted = await self.client.delete(f"/api/news/{news}", headers=self.alice)
        self.assertEqual(deleted.status_code, 204, deleted.text)
        async with self.sessions() as session:
            self.assertIsNone(await session.scalar(select(news_items.c.id).where(
                news_items.c.id == news)))
            self.assertIsNone(await session.scalar(select(collection_observations.c.news_item_id).where(
                collection_observations.c.news_item_id == news)))
        repeated = await self.client.delete(f"/api/news/{news}", headers=self.alice)
        self.assertEqual(repeated.status_code, 204)

    async def test_event_linked_news_is_preserved(self):
        run = await self.make_run(self.owner)
        news = await self.add_news(self.owner, run, "event")
        event_id, stamp = uuid4(), now()
        async with self.sessions.begin() as session:
            await session.execute(insert(events).values(
                id=event_id, owner_id=self.owner, seed_news_id=news, title="事件",
                identity=None, settings={}, created_at=stamp, updated_at=stamp))
            await session.execute(insert(event_news).values(
                event_id=event_id, news_item_id=news, fingerprint="fp", run_id=run,
                analyzed_at=stamp, evidence={}, decision={}))
        blocked = await self.client.delete(f"/api/news/{news}", headers=self.alice)
        self.assertEqual(blocked.status_code, 409)
        async with self.sessions() as session:
            self.assertIsNotNone(await session.scalar(select(news_items.c.id).where(
                news_items.c.id == news)))
            self.assertIsNotNone(await session.scalar(select(events.c.id).where(
                events.c.id == event_id)))
