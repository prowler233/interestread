"""验证设置归属、实际任务配置、账户初始化和权限边界。"""
import asyncio
import os
from unittest.mock import patch
from uuid import UUID, uuid4

from pydantic import SecretStr
from sqlalchemy import func, select

from config.agent_settings import AgentSettings
from config.crawl_settings import CrawlSettings, NewsNowSettings, PlatformSettings, PlatformSource, RAJSettings, RAJSource
from config.filter_settings import FilterSystemSettings, KeywordSettings
from src.ai_client import ServerAISettings
from src.db.tables import user_preferences, users
from src.schemas import AccountCredentials, RunCreate, UserPreferencesBody
from src.service.account_service import UsernameTaken, login, verify_password
from src.service.workflow.pipeline import prepare_run
from src.service.run_service import get_run_execution
from src.service.settings_service import create_user_with_preferences
from test_accounts import AccountDatabaseFixture


class SettingsTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.crawl = CrawlSettings(_env_file=None, newsnow=NewsNowSettings(enabled=False, headers={"Authorization": "header-secret"}),
            RAJ=RAJSettings(feeds=[RAJSource(id="public", name="公开来源", url="https://example.org/feed"),
                                  RAJSource(id="disabled", name="停用来源", enabled=False, url="https://example.org/off")]),
            platforms=PlatformSettings(sources=[PlatformSource(id="private", name="本地平台", site="reddit", command="search",
                args=["{query}"], fields={"title": "title", "url": "url"})]))
        self.filter_settings = FilterSystemSettings(_env_file=None)
        self.personal = UserPreferencesBody(default_task_type="workflow", source_ids=["public"], keyword={"include": ["current -> topic"]})
        self.enterContext(patch("src.service.settings_service.CrawlSettings.load", return_value=self.crawl))
        self.enterContext(patch("src.service.settings_service.FilterSystemSettings.load", return_value=self.filter_settings))
        self.enterContext(patch("src.service.settings_service.load_agent_settings", return_value=AgentSettings(_env_file=None,
            ai=ServerAISettings(provider="deepseek", models=["fixture"]))))

    def credentials_model(self, username="admin"):
        return AccountCredentials(username=username, password=SecretStr("fixture password for settings"))

    async def headers_for(self, credentials):
        result = await login(self.sessions, credentials, 3600)
        return self.headers(result["access_token"])

    async def test_bootstrap_current_config_and_real_task_with_admin_named_user(self):
        credentials = self.credentials_model()
        user, preferences = await create_user_with_preferences(self.sessions, credentials, self.personal)
        self.assertEqual(preferences.source_ids, ["public"])
        self.assertEqual(preferences.keyword, self.personal.keyword)
        async with self.sessions() as session:
            saved = (await session.execute(select(users).where(users.c.id == user.id))).mappings().one()
            saved_preferences = (await session.execute(select(user_preferences.c.preferences).where(
                user_preferences.c.user_id == user.id))).scalar_one()
        self.assertTrue(verify_password(credentials.password.get_secret_value(), saved["password_hash"]))
        self.assertEqual(set(saved_preferences), {"default_task_type", "source_ids", "keyword"})
        headers = await self.headers_for(credentials)
        response = await self.client.get("/api/me/settings", headers=headers)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.headers["Cache-Control"], "no-store")
        data = response.json()
        self.assertIsNone(data["preferences"]["hybrid_threshold"])
        self.assertEqual(data["effective"], {
            **data["preferences"], "hybrid_threshold": self.filter_settings.hybrid_threshold})
        self.assertEqual({data["origins"][key] for key in ("default_task_type", "source_ids", "keyword")}, {"user_preferences"})
        sources = {source["id"]: source for source in data["sources"]}
        self.assertFalse(sources["private"]["authorized"])
        self.assertEqual(sources["private"]["unavailable_reason"], "device_authorization_required")
        self.assertEqual(sources["disabled"]["unavailable_reason"], "disabled_by_server")
        for secret in ("model-secret", "header-secret", credentials.password.get_secret_value(), "password_hash", "api_key"):
            self.assertNotIn(secret, response.text)
        created = await self.client.post("/api/runs", headers=headers, json={})
        self.assertEqual(created.status_code, 202, created.text)
        run = await get_run_execution(self.sessions, UUID(created.json()["run_id"]))
        self.assertEqual(run["owner_id"], user.id)
        self.assertEqual(run["config_snapshot"]["filter"]["keyword"], saved_preferences["keyword"])
        self.assertFalse(run["config_snapshot"]["crawl"]["platforms"]["enabled"])
        with self.assertRaises(ValueError):
            prepare_run(RunCreate(task_type="workflow", source_ids=["private"]), owner_id=user.id)

    def test_workflow_without_source_override_uses_personal_sources_and_skips_unavailable(self):
        owner = uuid4()
        prefs = self.personal.model_copy(update={"source_ids": ["public", "private", "disabled"]})
        snapshot = prepare_run(RunCreate(task_type="workflow"), prefs, owner_id=owner)
        enabled = [s["id"] for s in snapshot["crawl"]["RAJ"]["feeds"] if s["enabled"]]
        self.assertEqual(enabled, ["public"])
        self.assertFalse(snapshot["crawl"]["platforms"]["enabled"])
        with self.assertRaises(ValueError):
            prepare_run(RunCreate(task_type="workflow", source_ids=["private"]), prefs, owner_id=owner)

    async def test_user_changes_do_not_change_server_or_other_users_and_old_snapshots_stay_frozen(self):
        user, _ = await create_user_with_preferences(self.sessions, self.credentials_model(), self.personal)
        headers = await self.headers_for(self.credentials_model())
        await self.register("bob")
        bob_headers = self.headers(await self.login("bob"))
        before = await self.client.post("/api/runs", headers=headers, json={})
        self.assertEqual(before.status_code, 202, before.text)
        run_id = UUID(before.json()["run_id"])
        frozen = (await get_run_execution(self.sessions, run_id))["config_snapshot"]
        self.filter_settings.search_max_terms = 8
        current = (await self.client.get("/api/me/settings", headers=headers)).json()
        bob = (await self.client.get("/api/me/settings", headers=bob_headers)).json()
        self.assertEqual(current["effective"]["keyword"]["include"], ["current -> topic"])
        self.assertEqual(bob["effective"]["keyword"]["include"], [])
        self.assertEqual(bob["effective"]["source_ids"], [])
        updated = await self.client.put("/api/me/preferences", headers=headers,
            json={"default_task_type": "workflow", "keyword": {"include": ["personal"], "exclude": []}})
        self.assertEqual(updated.status_code, 200)
        after = (await self.client.get("/api/me/settings", headers=headers)).json()
        self.assertEqual(after["effective"]["keyword"]["include"], ["personal"])
        self.assertNotEqual(after["origins"]["source_ids"], "user_preferences")
        self.assertEqual((await get_run_execution(self.sessions, run_id))["config_snapshot"], frozen)
        self.assertEqual(self.filter_settings.search_max_terms, 8)
        for kwargs in ({}, {"headers": self.headers("shared-business-key")}):
            self.assertEqual((await self.client.get("/api/me/settings", **kwargs)).status_code, 401)
        self.assertEqual((await self.client.put("/api/me/preferences", headers=headers,
            json={"runtime": {"token_budget": 999999}})).status_code, 422)

    async def test_personal_vector_threshold_isolated_resettable_and_frozen_in_workflow(self):
        self.filter_settings.hybrid_threshold = 0.63
        credentials = self.credentials_model()
        await create_user_with_preferences(self.sessions, credentials, self.personal)
        headers = await self.headers_for(credentials)
        await self.register("bob")
        bob_headers = self.headers(await self.login("bob"))
        body = self.personal.model_dump(mode="json")

        rejected = await self.client.put("/api/me/preferences", headers=headers,
            json={**body, "hybrid_threshold": 1.01})
        self.assertEqual(rejected.status_code, 422)
        saved = await self.client.put("/api/me/preferences", headers=headers,
            json={**body, "hybrid_threshold": 0.0})
        self.assertEqual(saved.status_code, 200, saved.text)
        own = (await self.client.get("/api/me/settings", headers=headers)).json()
        other = (await self.client.get("/api/me/settings", headers=bob_headers)).json()
        self.assertEqual(own["preferences"]["hybrid_threshold"], 0.0)
        self.assertEqual(own["effective"]["hybrid_threshold"], 0.0)
        self.assertEqual(own["origins"]["hybrid_threshold"], "user_preferences")
        self.assertEqual(other["effective"]["hybrid_threshold"], 0.63)

        first = await self.client.post("/api/runs", headers=headers, json={})
        self.assertEqual(first.status_code, 202, first.text)
        first_id = UUID(first.json()["run_id"])
        await self.client.put("/api/me/preferences", headers=headers, json={**body, "hybrid_threshold": None})
        reset = (await self.client.get("/api/me/settings", headers=headers)).json()
        self.assertIsNone(reset["preferences"]["hybrid_threshold"])
        self.assertEqual(reset["effective"]["hybrid_threshold"], 0.63)
        self.assertEqual(reset["origins"]["hybrid_threshold"], "server_config")

        second = await self.client.post("/api/runs", headers=headers, json={})
        self.assertEqual(second.status_code, 202, second.text)
        first_snapshot = (await get_run_execution(self.sessions, first_id))["config_snapshot"]
        second_snapshot = (await get_run_execution(self.sessions, UUID(second.json()["run_id"])))["config_snapshot"]
        self.assertEqual(first_snapshot["filter"]["hybrid_threshold"], 0.0)
        self.assertEqual(second_snapshot["filter"]["hybrid_threshold"], 0.63)

    async def test_concurrent_bootstrap_does_not_overwrite_existing_account_or_preferences(self):
        credentials = self.credentials_model()
        values = await asyncio.gather(*(create_user_with_preferences(self.sessions, credentials) for _ in range(2)),
                                      return_exceptions=True)
        self.assertEqual(sum(isinstance(value, UsernameTaken) for value in values), 1)
        user, preferences = next(value for value in values if not isinstance(value, Exception))
        headers = await self.headers_for(credentials)
        await self.client.put("/api/me/preferences", headers=headers,
                              json={"keyword": {"include": ["user edited"], "exclude": []}})
        with self.assertRaises(UsernameTaken):
            await create_user_with_preferences(self.sessions, AccountCredentials(username="admin", password="different long password"))
        async with self.sessions() as session:
            self.assertEqual((await session.execute(select(func.count()).select_from(users))).scalar_one(), 1)
            saved = (await session.execute(select(user_preferences.c.preferences))).scalar_one()
        self.assertEqual(saved["keyword"]["include"], ["user edited"])
        self.assertEqual((await self.client.get("/api/me", headers=await self.headers_for(credentials))).json()["id"], str(user.id))

    async def test_config_failure_returns_safe_error(self):
        await self.register()
        headers = self.headers(await self.login())
        with patch("src.service.settings_service.CrawlSettings.load", side_effect=ValueError("sensitive configuration")):
            response = await self.client.get("/api/me/settings", headers=headers)
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("sensitive", response.text)

    async def test_personal_email_and_neutral_defaults_do_not_leak_or_auto_select_sources(self):
        preferences = self.personal.model_copy(update={"notification_email": "owner@example.org"})
        await create_user_with_preferences(self.sessions, self.credentials_model(), preferences)
        admin_headers = await self.headers_for(self.credentials_model())
        await self.register("bob")
        headers = self.headers(await self.login("bob"))
        with patch.dict(os.environ, {"TASK_DEFAULT_TASK_TYPE": "workflow", "FILTER_KEYWORD__INCLUDE": '["global-personal-word"]',
                                    "SMTP_TO_EMAIL": "global@example.org"}):
            own = (await self.client.get("/api/me/settings", headers=admin_headers)).json()
            other = (await self.client.get("/api/me/settings", headers=headers)).json()
            self.assertEqual(own["effective"]["notification_email"], "owner@example.org")
            self.assertEqual(other["effective"], {"default_task_type": "agent", "source_ids": [],
                "keyword": {"include": [], "exclude": []}, "notification_email": None,
                "hybrid_threshold": self.filter_settings.hybrid_threshold})
            empty = await self.client.post("/api/runs", headers=headers, json={"task_type": "workflow"})
            self.assertEqual(empty.status_code, 422)
            self.assertIn("选择至少一个可用的 Workflow 来源", empty.json()["detail"])
            response = await self.client.post("/api/runs", headers=headers,
                json={"task_type": "workflow", "source_ids": ["public"]})
            self.assertEqual(response.status_code, 202, response.text)
            snapshot = (await get_run_execution(self.sessions, UUID(response.json()["run_id"])))["config_snapshot"]
            self.assertEqual(snapshot["filter"]["keyword"], {"include": [], "exclude": []})
            self.assertNotIn("notification_email", str(snapshot))
            self.assertNotIn("owner@example.org", str(snapshot))
