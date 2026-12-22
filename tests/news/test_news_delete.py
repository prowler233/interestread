"""验证资讯库单条删除、一键清空与归属隔离。"""
from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, insert, select

from tests.accounts.test_accounts import AccountDatabaseFixture
from src.db.database import now
from src.db.tables import collection_observations, news_items, processing_runs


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

    async def add_news(self, owner, run_id, suffix, position=1):
        news_id, stamp = uuid4(), now()
        async with self.sessions.begin() as session:
            await session.execute(insert(news_items).values(
                id=news_id, owner_id=owner, title="资讯" + suffix,
                url="https://example.org/" + suffix,
                normalized_url="https://example.org/" + suffix,
                channel="feed", source_id="wire", source_excerpt="",
                filter_status="kept", filter_reason="", tags=[], last_run_id=run_id,
                first_seen_at=stamp, last_seen_at=stamp))
            await session.execute(insert(collection_observations).values(
                run_id=run_id, position=position, observed_at=stamp, news_item_id=news_id,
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

    async def test_clear_all_removes_own_news_and_observations_only(self):
        run = await self.make_run(self.owner)
        first = await self.add_news(self.owner, run, "one", position=1)
        second = await self.add_news(self.owner, run, "two", position=2)
        bob_run = await self.make_run(self.bob_id)
        bob_news = await self.add_news(self.bob_id, bob_run, "bob")
        response = await self.client.delete("/api/news", headers=self.alice)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json(), {"deleted": 2})
        async with self.sessions() as session:
            self.assertEqual(await session.scalar(select(func.count()).select_from(news_items)
                .where(news_items.c.owner_id == self.owner)), 0)
            self.assertEqual(await session.scalar(select(func.count()).select_from(collection_observations)
                .where(collection_observations.c.news_item_id.in_([first, second]))), 0)
            self.assertIsNotNone(await session.scalar(select(news_items.c.id).where(
                news_items.c.id == bob_news)))
            self.assertIsNotNone(await session.scalar(select(processing_runs.c.id).where(
                processing_runs.c.id == run)))
        again = await self.client.delete("/api/news", headers=self.alice)
        self.assertEqual(again.status_code, 200, again.text)
        self.assertEqual(again.json(), {"deleted": 0})
        bob_cleared = await self.client.delete("/api/news", headers=self.bob)
        self.assertEqual(bob_cleared.status_code, 200, bob_cleared.text)
        self.assertEqual(bob_cleared.json(), {"deleted": 1})

    async def test_event_tracking_endpoints_are_gone(self):
        for method, path, body in (
            ("POST", "/api/events", {}),
            ("GET", "/api/events", None),
            ("GET", f"/api/events/{uuid4()}", None),
            ("POST", f"/api/events/{uuid4()}/refresh", {}),
        ):
            response = await self.client.request(method, path, headers=self.alice, json=body)
            self.assertEqual(response.status_code, 404)
