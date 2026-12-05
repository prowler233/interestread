"""验证个人设置真正迁出文件、迁移失败保护、重跑及新账户隔离。"""
import json
import os
import tempfile
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from alembic import command
from alembic.config import Config
from dotenv import dotenv_values
from sqlalchemy import delete, select, update
import yaml

from config.filter_settings import FilterSystemSettings
from src.db.tables import users, user_preferences
from src.schemas import AccountCredentials, UserPreferencesBody
from src.service.account_service import get_preferences, save_preferences
from src.service.preference_migration_service import migrate_personal_settings
from src.service.settings_service import create_user_with_preferences
from test_accounts import AccountDatabaseFixture


class PreferenceMigrationTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        (self.root / "config").mkdir()
        (self.root / "config/filter.yaml").write_text('search_max_terms: 4\nsearch_max_chars: 200\nkeyword: {include: [legacy], exclude: []}\n', encoding="utf-8")
        (self.root / "config/task.yaml").write_text('default_task_type: agent\n', encoding="utf-8")
        (self.root / ".env").write_text('DATABASE_URL=private-connection\nFILTER_AI__API_KEY=private-key\nSMTP_FROM_EMAIL=sender@example.org\nSMTP_TO_EMAIL=owner@example.org\nFILTER_KEYWORD__INCLUDE=\'["legacy"]\'\n', encoding="utf-8")
        self.user, _ = await create_user_with_preferences(self.sessions,
            AccountCredentials(username="admin", password="fixture password for migration"),
            UserPreferencesBody(default_task_type="agent", source_ids=["public"], keyword={"include": ["legacy"]}))

    async def test_commits_personal_settings_then_cleans_all_legacy_fields_and_retries(self):
        with patch.dict(os.environ, {}, clear=True):
            result = await migrate_personal_settings(self.sessions, "admin", self.root)
            self.assertTrue(result["files_cleaned"])
            self.assertTrue(result["notification_email_saved"])
            self.assertNotIn("owner@example.org", json.dumps(result))
            preferences = await get_preferences(self.sessions, self.user.id)
            self.assertEqual(preferences.notification_email, "owner@example.org")
            self.assertEqual(preferences.source_ids, ["public"])
            self.assertEqual(preferences.keyword.include, ["legacy"])
            self.assertFalse((self.root / "config/task.yaml").exists())
            self.assertEqual(set(yaml.safe_load((self.root / "config/filter.yaml").read_text())), {"search_max_terms", "search_max_chars"})
            env = dotenv_values(self.root / ".env")
            self.assertEqual(env, {"DATABASE_URL": "private-connection", "FILTER_AI__API_KEY": "private-key", "SMTP_FROM_EMAIL": "sender@example.org"})
            await migrate_personal_settings(self.sessions, "admin", self.root)
            self.assertEqual(await get_preferences(self.sessions, self.user.id), preferences)

    async def test_conflict_and_unknown_user_preserve_files_and_database(self):
        await save_preferences(self.sessions, self.user.id, UserPreferencesBody(keyword={"include": ["edited"]}))
        before = {path: path.read_bytes() for path in (self.root / ".env", self.root / "config/filter.yaml", self.root / "config/task.yaml")}
        for username in ("admin", "missing"):
            with self.assertRaises(ValueError):
                await migrate_personal_settings(self.sessions, username, self.root)
        self.assertEqual({path: path.read_bytes() for path in before}, before)
        self.assertEqual((await get_preferences(self.sessions, self.user.id)).keyword.include, ["edited"])

    async def test_multiline_environment_personal_json_is_completely_removed(self):
        (self.root / ".env").write_text('FILTER_KEYWORD=\'{\n"include": ["legacy"],\n"exclude": []\n}\'\nFILTER_AI__API_KEY=private-key\n', encoding="utf-8")
        with patch.dict(os.environ, {}, clear=True):
            await migrate_personal_settings(self.sessions, "admin", self.root)
        text = (self.root / ".env").read_text()
        self.assertNotIn("legacy", text)
        self.assertEqual(dotenv_values(stream=StringIO(text)), {"FILTER_AI__API_KEY": "private-key"})

    async def test_cleanup_interruption_keeps_server_secrets_and_can_retry(self):
        original = (self.root / ".env").read_bytes()
        with patch("src.service.preference_migration_service.os.replace", side_effect=OSError("fixture interrupted")):
            with self.assertRaises(OSError):
                await migrate_personal_settings(self.sessions, "admin", self.root)
        self.assertEqual((self.root / ".env").read_bytes(), original)
        self.assertEqual((await get_preferences(self.sessions, self.user.id)).notification_email, "owner@example.org")
        self.assertEqual(list((self.root / "config").glob(".personal-settings-*")), [])
        await migrate_personal_settings(self.sessions, "admin", self.root)
        self.assertNotIn("SMTP_TO_EMAIL", dotenv_values(self.root / ".env"))

    async def test_database_backfill_keeps_existing_values_and_neutralizes_missing_users(self):
        other = await self.register("other")
        async with self.engine.begin() as connection:
            await connection.execute(delete(user_preferences).where(user_preferences.c.user_id != self.user.id))
            def migrate(sync):
                config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
                config.attributes["connection"] = sync
                command.stamp(config, "20261201_14")
                command.upgrade(config, "20261202_15")
            await connection.run_sync(migrate)
        admin = await get_preferences(self.sessions, self.user.id)
        self.assertEqual(admin.keyword.include, ["legacy"])
        async with self.sessions() as session:
            rows = (await session.execute(select(user_preferences.c.preferences))).scalars().all()
        self.assertEqual(len(rows), 2)
        neutral = next(row for row in rows if row["source_ids"] == [])
        self.assertEqual(neutral["keyword"], {"include": [], "exclude": []})
        self.assertEqual(neutral["default_task_type"], "agent")
