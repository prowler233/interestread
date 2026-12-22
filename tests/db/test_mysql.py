"""MySQL-specific behavior required by the existing domain SQL expressions."""
import asyncio
from uuid import UUID, uuid4
from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError
from src.db.database import now
from src.db.mysql import insert, transaction_lock
from src.db.tables import users, user_preferences
from tests.accounts.test_accounts import AccountDatabaseFixture


class MySQLStorageTests(AccountDatabaseFixture):
    async def test_initialize_database_creates_missing_database_and_applies_baseline(self):
        from sqlalchemy import create_engine, inspect
        from src.db.initialization import initialize_database
        from src.db.settings import DatabaseSettings

        url = DatabaseSettings().sqlalchemy_url()
        name = "test_initialize_" + uuid4().hex
        admin = create_engine(url._replace(database=None), isolation_level="AUTOCOMMIT", hide_parameters=True)
        try:
            await asyncio.to_thread(initialize_database, url.set(database=name))
            engine = create_engine(url.set(database=name), hide_parameters=True)
            try:
                with engine.connect() as connection:
                    self.assertIn("news_items", inspect(connection).get_table_names())
                    self.assertIn("run_notification_outbox", inspect(connection).get_table_names())
                    self.assertEqual(connection.exec_driver_sql(
                        "SELECT COUNT(*) FROM alembic_version").scalar_one(), 1)
            finally:
                engine.dispose()
        finally:
            with admin.connect() as connection:
                connection.exec_driver_sql(f'DROP DATABASE IF EXISTS `{name}`')
            admin.dispose()

    async def test_uuid_and_utc_json_roundtrip_preserve_values(self):
        owner = UUID((await self.register())["id"])
        payload = {"text": "正文" * 40000, "tags": ["科技", "硬件"], "enabled": False}
        async with self.sessions.begin() as session:
            await session.execute(update(user_preferences).where(user_preferences.c.user_id == str(owner))
                                  .values(preferences=payload, updated_at=now()))
        async with self.sessions() as session:
            row = (await session.execute(select(user_preferences))).mappings().one()
        self.assertEqual(row['user_id'], owner)
        self.assertEqual(row['preferences'], payload)
        self.assertEqual(row['updated_at'].utcoffset().total_seconds(), 0)

    async def test_returning_reads_updated_and_deleted_values(self):
        owner = UUID((await self.register())["id"])
        async with self.sessions.begin() as session:
            changed = await session.scalar(update(users).where(users.c.id == owner)
                .values(username='renamed').returning(users.c.username))
            self.assertEqual(changed, 'renamed')
            removed = await session.scalar(delete(users).where(users.c.id == owner).returning(users.c.username))
            self.assertEqual(removed, 'renamed')

    async def test_named_lock_is_released_at_transaction_end(self):
        async with self.sessions.begin() as first:
            self.assertTrue(await transaction_lock(first, 'test-lock'))
            async with self.sessions.begin() as second:
                self.assertFalse(await transaction_lock(second, 'test-lock', wait=False))
        async with self.sessions.begin() as third:
            self.assertTrue(await transaction_lock(third, 'test-lock', wait=False))

    async def test_conflict_handling_does_not_hide_foreign_key_errors(self):
        async with self.sessions.begin() as session:
            with self.assertRaises(IntegrityError):
                await session.execute(insert(user_preferences).values(user_id=uuid4(), preferences={},
                    updated_at=now()).on_conflict_do_nothing())
