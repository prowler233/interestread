"""验证旧 AI 配置实际迁移、主密钥初始化、冲突保护和中断重跑。"""
import json
import os
import tempfile
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

from cryptography.fernet import Fernet
from dotenv import dotenv_values
from sqlalchemy import select

from config.agent_settings import AgentSettings
from src.ai_client import ServerAISettings
from src.db.database import now
from src.db.tables import user_credentials
from src.service.credential_migration_service import migrate_ai_credentials, replace_file
from src.service.credential_service import read_credential
from test_accounts import AccountDatabaseFixture


class CredentialMigrationTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.owner = UUID((await self.register("admin"))["id"])
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        (self.root / "config").mkdir()
        self.env = self.root / ".env"
        self.agent = self.root / "config/agent.yaml"
        self.env.write_text("SMTP_PASSWORD=keep-server-value\nFILTER_AI__URL=https://api.deepseek.com/\n"
                            "FILTER_AI__API_KEY=old-analysis-secret\n", encoding="utf-8")
        self.agent.write_text("ai:\n  provider: deepseek\n  models: [deepseek-flash]\n  url: null\n  api_key: ''\n",
                              encoding="utf-8")
        # 不让测试进程的真实部署变量决定临时配置的主密钥。
        self.enterContext(patch.dict(os.environ, {}, clear=False))
        for name in ("USER_CREDENTIALS_ENCRYPTION_KEY", "FILTER_AI__API_KEY", "FILTER_AI__URL",
                     "AGENT_AI__API_KEY", "AGENT_AI__URL", "SEARCH_AI__API_KEY", "WEB_SEARCH_API_KEY"):
            os.environ.pop(name, None)

    async def test_real_migration_separates_keys_and_preserves_server_values(self):
        result = await migrate_ai_credentials(self.sessions, "admin", self.root)
        self.assertEqual(result["migrated"], [{"purpose": "analysis", "provider": "deepseek"}])
        self.assertNotIn("old-analysis-secret", str(result))
        values = dotenv_values(self.env)
        self.assertEqual(values["SMTP_PASSWORD"], "keep-server-value")
        self.assertNotIn("FILTER_AI__API_KEY", values)
        self.assertNotIn("FILTER_AI__URL", values)
        self.assertTrue(values["USER_CREDENTIALS_ENCRYPTION_KEY"])
        self.assertNotIn("api_key", self.agent.read_text())
        self.assertNotIn("url:", self.agent.read_text())
        async with self.sessions() as session:
            rows = (await session.execute(select(user_credentials))).mappings().all()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["purpose"], "analysis")
        self.assertNotIn("old-analysis-secret", str(rows))
        with patch.dict(os.environ, {"USER_CREDENTIALS_ENCRYPTION_KEY": values["USER_CREDENTIALS_ENCRYPTION_KEY"]}):
            self.assertEqual((await read_credential(self.sessions, self.owner, "analysis", "deepseek")).get_secret_value(),
                             "old-analysis-secret")
        before = self.env.read_bytes(), self.agent.read_bytes()
        rerun = await migrate_ai_credentials(self.sessions, "admin", self.root)
        self.assertEqual(rerun["migrated"], [])
        self.assertEqual(before, (self.env.read_bytes(), self.agent.read_bytes()))
        self.assertEqual(list(self.root.glob(".credential-migration-*")), [])

    async def test_distinct_search_key_has_its_own_record(self):
        with self.env.open("a") as handle:
            handle.write("SEARCH_AI__API_KEY=separate-search-secret\n")
        await migrate_ai_credentials(self.sessions, "admin", self.root)
        values = dotenv_values(self.env)
        with patch.dict(os.environ, {"USER_CREDENTIALS_ENCRYPTION_KEY": values["USER_CREDENTIALS_ENCRYPTION_KEY"]}):
            first = await read_credential(self.sessions, self.owner, "analysis", "deepseek")
            second = await read_credential(self.sessions, self.owner, "search", "deepseek")
        self.assertNotEqual(first.get_secret_value(), second.get_secret_value())
        self.assertNotIn("SEARCH_AI__API_KEY", values)

    async def test_database_conflict_preserves_existing_key_and_source_files(self):
        master = Fernet.generate_key()
        with self.env.open("a") as handle:
            handle.write("USER_CREDENTIALS_ENCRYPTION_KEY=" + master.decode() + "\n")
        payload = {"user_id": str(self.owner), "purpose": "analysis", "provider": "deepseek", "api_key": "existing-user-secret"}
        async with self.sessions.begin() as session:
            await session.execute(user_credentials.insert().values(user_id=self.owner, purpose="analysis", provider="deepseek",
                encrypted_key=Fernet(master).encrypt(json.dumps(payload).encode()).decode(), updated_at=now()))
        before = self.env.read_bytes(), self.agent.read_bytes()
        with self.assertRaisesRegex(ValueError, "冲突"):
            await migrate_ai_credentials(self.sessions, "admin", self.root)
        self.assertEqual(before, (self.env.read_bytes(), self.agent.read_bytes()))

    async def test_cleanup_interruption_keeps_master_and_can_retry_without_overwrite(self):
        calls = []
        def interrupted(path, expected, content):
            calls.append(path)
            if len(calls) == 2:
                raise OSError("模拟清理中断")
            replace_file(path, expected, content)
        with patch("src.service.credential_migration_service.replace_file", side_effect=interrupted):
            with self.assertRaises(OSError):
                await migrate_ai_credentials(self.sessions, "admin", self.root)
        values = dotenv_values(self.env)
        self.assertEqual(values["FILTER_AI__API_KEY"], "old-analysis-secret")
        self.assertTrue(values["USER_CREDENTIALS_ENCRYPTION_KEY"])
        await migrate_ai_credentials(self.sessions, "admin", self.root)
        self.assertNotIn("FILTER_AI__API_KEY", dotenv_values(self.env))
        with patch.dict(os.environ, {"USER_CREDENTIALS_ENCRYPTION_KEY": values["USER_CREDENTIALS_ENCRYPTION_KEY"]}):
            self.assertEqual((await read_credential(self.sessions, self.owner, "analysis", "deepseek")).get_secret_value(),
                             "old-analysis-secret")

    async def test_missing_owner_unknown_host_and_environment_credentials_do_not_mutate_files(self):
        before = self.env.read_bytes(), self.agent.read_bytes()
        with self.assertRaises(ValueError):
            await migrate_ai_credentials(self.sessions, "missing", self.root)
        self.assertEqual(before, (self.env.read_bytes(), self.agent.read_bytes()))
        self.env.write_text(self.env.read_text().replace("api.deepseek.com", "unknown.example"))
        changed = self.env.read_bytes()
        with self.assertRaisesRegex(ValueError, "不一致"):
            await migrate_ai_credentials(self.sessions, "admin", self.root)
        self.assertEqual(changed, self.env.read_bytes())
        with patch.dict(os.environ, {"FILTER_AI__API_KEY": "exported-secret"}):
            with self.assertRaisesRegex(ValueError, "进程环境"):
                await migrate_ai_credentials(self.sessions, "admin", self.root)

    async def test_malformed_yaml_error_never_echoes_a_legacy_secret(self):
        self.agent.write_text('ai: [api_key: sensitive-legacy-value', encoding="utf-8")
        with self.assertRaises(ValueError) as error:
            await migrate_ai_credentials(self.sessions, "admin", self.root)
        self.assertNotIn("sensitive-legacy-value", str(error.exception))
        self.assertIn("FILTER_AI__API_KEY", dotenv_values(self.env))

    def test_server_ai_policy_cannot_accept_personal_key_or_endpoint(self):
        for forbidden in ({"api_key": "secret"}, {"url": "https://api.deepseek.com/"}):
            with self.subTest(field=next(iter(forbidden))), self.assertRaises(ValueError):
                ServerAISettings(**forbidden)
        settings = AgentSettings(_env_file=None, ai=ServerAISettings(models=["deepseek-flash"]))
        self.assertNotIn("api_key", settings.model_dump()["ai"])
        self.assertNotIn("url", settings.model_dump()["ai"])

    async def test_empty_master_placeholder_is_replaced_once(self):
        with self.env.open("a") as handle:
            handle.write("USER_CREDENTIALS_ENCRYPTION_KEY=\n")
        await migrate_ai_credentials(self.sessions, "admin", self.root)
        self.assertEqual(self.env.read_text().count("USER_CREDENTIALS_ENCRYPTION_KEY="), 1)
        self.assertTrue(dotenv_values(self.env)["USER_CREDENTIALS_ENCRYPTION_KEY"])
