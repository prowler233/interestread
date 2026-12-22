"""使用隔离 MySQL 模式验证账户、会话和个人配置边界。"""
import asyncio
import os
from tempfile import TemporaryDirectory
from unittest.mock import patch
import unittest
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import httpx
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import func, select, text, update
from src.db.mysql import async_sessionmaker, create_async_engine

from src.api.settings import APISettings
from src.db.settings import DatabaseSettings
from src.db.database import now
from src.db.tables import metadata, user_preferences, user_sessions, users
from src.api.app import create_app
from src.contracts.schemas import UserPreferencesBody
from src.accounts.auth import hash_password, token_digest, verify_password


class AccountUnitTests(unittest.TestCase):
    def test_password_salts_and_verification(self):
        first, second = hash_password("a valid password"), hash_password("a valid password")
        self.assertNotEqual(first, second)
        self.assertTrue(verify_password("a valid password", first))
        self.assertFalse(verify_password("wrong password", first))
        self.assertNotIn("a valid password", first)

    def test_preferences_reject_secrets_unknown_fields_and_invalid_keywords(self):
        for body in ({"user_id": str(uuid4())}, {"api_key": "secret"},
                     {"source_ids": [" "]},
                     {"keyword": {"include": ["a& -> tag"]}},
                     {"keyword": {"exclude": [""]}}):
            with self.subTest(body=body), self.assertRaises(ValueError):
                UserPreferencesBody.model_validate(body)


class AccountDatabaseFixture(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.schema = "test_accounts_" + uuid4().hex
        directory = self.enterContext(TemporaryDirectory())
        self.enterContext(patch("src.accounts.admin.REGISTRATION_FILE", Path(directory)/"registration.json"))
        self.enterContext(patch.dict(os.environ, {"TASK_QUEUE_NAME": self.schema}))
        url = DatabaseSettings().sqlalchemy_url()
        self.admin = create_async_engine(url)
        async with self.admin.begin() as connection:
            await connection.execute(text(f'CREATE DATABASE `{self.schema}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs'))
        self.engine = create_async_engine(url.set(database=self.schema))
        self.sessions = async_sessionmaker(self.engine)
        async with self.engine.begin() as connection:
            await connection.run_sync(metadata.create_all)
        self.settings = APISettings(_env_file=None, registration_enabled=True, auth_enabled=True,
                                    key=SecretStr("shared-business-key"))
        app = create_app(session_factory=self.sessions, api_settings=self.settings)
        app.state.sessions = self.sessions
        app.state.api_settings = self.settings
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")

    async def asyncTearDown(self):
        await self.client.aclose()
        await self.engine.dispose()
        async with self.admin.begin() as connection:
            await connection.execute(text(f'DROP DATABASE `{self.schema}`'))
        await self.admin.dispose()

    def credentials(self, username="alice"):
        return {"username": username, "password": "correct horse battery staple"}

    async def signup(self,username):
        email = uuid4().hex+"@example.org"
        with patch("src.accounts.recovery.send_code") as mail:
            sent = await self.client.post("/api/auth/register-code",json={"email":email})
        self.assertEqual(sent.status_code,202,sent.text)
        return {**self.credentials(username),"email":email,"code":mail.call_args.args[1]}

    async def register(self, username="alice"):
        response = await self.client.post("/api/auth/register", json=await self.signup(username))
        self.assertEqual(response.status_code, 201, response.text)
        return response.json()

    async def login(self, username="alice"):
        response = await self.client.post("/api/auth/login", json=self.credentials(username))
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.headers["Cache-Control"], "no-store")
        return response.json()["access_token"]

    def headers(self, token):
        return {"Authorization": "Bearer " + token}


class AccountDatabaseTests(AccountDatabaseFixture):
    async def test_operator_reset_preserves_account_and_revokes_only_its_sessions(self):
        from src.contracts.schemas import AccountCredentials
        from src.accounts.auth import InvalidSession, reset_password
        account = await self.register("admin")
        await self.register("other")
        old = [await self.login("admin"), await self.login("admin")]
        other = await self.login("other")
        prefs = {"default_task_type": "workflow", "source_ids": ["wire"]}
        saved = await self.client.put("/api/me/preferences", json=prefs, headers=self.headers(old[0]))
        body = {"username": "admin", "password": "another long passphrase"}
        await reset_password(self.sessions, AccountCredentials(**body))
        for token in old:
            self.assertEqual((await self.client.get("/api/me", headers=self.headers(token))).status_code, 401)
        self.assertEqual((await self.client.get("/api/me", headers=self.headers(other))).status_code, 200)
        self.assertEqual((await self.client.post("/api/auth/login", json=self.credentials("admin"))).status_code, 401)
        token = (await self.client.post("/api/auth/login", json=body)).json()["access_token"]
        self.assertEqual((await self.client.get("/api/me", headers=self.headers(token))).json(), account)
        self.assertEqual((await self.client.get("/api/me/preferences", headers=self.headers(token))).json(), saved.json())
        with self.assertRaises(InvalidSession):
            await reset_password(self.sessions, AccountCredentials(**self.credentials("missing")))

    async def test_browser_and_password_rotation(self):
        self.settings.public_mode = True
        self.client.base_url = "https://test"
        await self.register()
        old = self.headers(await self.login())
        web = {"X-InterestRead": "web"}
        response = await self.client.post("/api/auth/web-login", headers=web, json=self.credentials())
        self.assertEqual(set(response.json()), {"expires_at"})
        for flag in ("HttpOnly", "SameSite=strict", "Secure", "__Host-ir_session"):
            self.assertIn(flag, response.headers["set-cookie"])
        self.assertEqual((await self.client.get("/api/me", headers=web)).status_code, 200)
        for headers in ({}, self.headers("shared-business-key"), {**web, **self.headers("bad")}):
            self.assertEqual((await self.client.get("/api/runs", headers=headers)).status_code, 401)
        body = {"current_password": "wrong password", "new_password": "new strong password"}
        self.assertEqual((await self.client.put("/api/me/password", json=body, headers=web)).status_code, 403)
        body["current_password"] = self.credentials()["password"]
        self.assertEqual((await self.client.put("/api/me/password", json=body, headers=web)).status_code, 204)
        for headers in (old, web):
            self.assertEqual((await self.client.get("/api/me", headers=headers)).status_code, 401)
        self.assertEqual((await self.client.post("/api/auth/login", json=self.credentials())).status_code, 401)
        self.assertEqual((await self.client.post("/api/auth/login",
            json={"username": "alice", "password": body["new_password"]})).status_code, 200)

    async def test_rate_limit_across_sessions_and_registration(self):
        self.settings.registrations_per_hour = self.settings.requests_per_minute = 1
        await self.register()
        denied = await self.client.post("/api/auth/register", json=await self.signup("bob"))
        self.assertEqual(denied.status_code, 429)
        self.assertGreater(int(denied.headers["retry-after"]), 0)
        first, second = await self.login(), await self.login()
        self.assertEqual((await self.client.get("/api/me", headers=self.headers(first))).status_code, 200)
        self.assertEqual((await self.client.get("/api/runs", headers=self.headers(second))).status_code, 429)
        self.assertEqual((await self.client.post("/api/auth/logout", headers=self.headers(first))).status_code, 204)

    async def test_login_limits_and_unavailable_redis(self):
        self.settings.login_per_minute = 1
        await self.register()
        token = await self.login()
        denied = await self.client.post("/api/auth/login", json=self.credentials())
        self.assertEqual(denied.status_code, 429)
        with patch("src.tasks.limits.Redis.from_url", side_effect=OSError("private details")):
            failed = await self.client.get("/api/me", headers=self.headers(token))
            self.assertEqual(failed.status_code, 503)
            self.assertNotIn("private details", failed.text)
            logged_out = await self.client.post("/api/auth/logout", headers=self.headers(token))
            self.assertEqual(logged_out.status_code, 204)
        self.assertEqual((await self.client.get("/api/me", headers=self.headers(token))).status_code, 401)

    async def test_register_login_profile_and_no_plaintext_persistence(self):
        user = await self.register("Alice")
        self.assertEqual(user["username"], "alice")
        self.assertEqual(set(user), {"id", "username", "created_at"})
        token = await self.login("ALICE")
        profile = await self.client.get("/api/me", headers=self.headers(token))
        self.assertEqual(profile.json(), user)
        self.assertEqual(profile.headers["Cache-Control"], "no-store")
        async with self.sessions() as session:
            stored = (await session.execute(select(users))).mappings().one()
            saved_session = (await session.execute(select(user_sessions))).mappings().one()
        self.assertNotIn(self.credentials()["password"], str(stored))
        self.assertNotIn(token, str(saved_session))
        self.assertEqual(saved_session["token_hash"], token_digest(token))
        self.assertEqual(saved_session["expires_at"] - saved_session["created_at"],
                         timedelta(seconds=self.settings.session_ttl_seconds))

    async def test_registration_switch_duplicate_and_concurrent_normalized_username(self):
        self.settings.registration_enabled = False
        self.assertEqual((await self.client.post("/api/auth/register", json=dict(self.credentials(),email="test@example.org",code="0"*5))).status_code, 403)
        self.settings.registration_enabled = True
        bodies = [await self.signup(name) for name in ("Alice","ALICE")]
        replies = await asyncio.gather(*(self.client.post("/api/auth/register",json=b) for b in bodies))
        self.assertEqual(sorted(response.status_code for response in replies), [201, 409])
        self.assertEqual((await self.client.post("/api/auth/register", json=await self.signup("alice"))).status_code, 409)

    async def test_invalid_credentials_missing_and_foreign_tokens(self):
        await self.register()
        responses = []
        for body in ({**self.credentials(), "password": "incorrect password"}, self.credentials("unknown")):
            response = await self.client.post("/api/auth/login", json=body)
            self.assertEqual(response.status_code, 401)
            payload = response.json()
            # 每次请求都有独立的关联 ID，业务错误内容应保持一致。
            payload.pop("request_id")
            payload.pop("trace_id")
            responses.append(payload)
        self.assertEqual(*responses)
        for token in ("", "unknown", "shared-business-key"):
            self.assertEqual((await self.client.get("/api/me", headers=self.headers(token))).status_code, 401)
        token = await self.login()
        # 用户令牌访问个人业务范围，共享密钥只访问系统范围。
        self.assertEqual((await self.client.get("/api/runs", headers=self.headers(token))).status_code, 200)
        self.assertEqual((await self.client.get("/api/runs", headers=self.headers("shared-business-key"))).status_code, 200)

    async def test_logout_revokes_only_current_session_and_expiry_is_enforced(self):
        await self.register()
        first, second = await self.login(), await self.login()
        logout = await self.client.post("/api/auth/logout", headers=self.headers(first))
        self.assertEqual(logout.status_code, 204)
        self.assertEqual(logout.content, b"")
        self.assertEqual((await self.client.get("/api/me", headers=self.headers(first))).status_code, 401)
        self.assertEqual((await self.client.get("/api/me", headers=self.headers(second))).status_code, 200)
        async with self.sessions.begin() as session:
            await session.execute(update(user_sessions).values(expires_at=now() - timedelta(seconds=1)))
        self.assertEqual((await self.client.get("/api/me", headers=self.headers(second))).status_code, 401)
        self.assertEqual((await self.client.put("/api/me/preferences", json={}, headers=self.headers(second))).status_code, 401)

    async def test_disabled_account_cannot_login_or_use_existing_session(self):
        await self.register()
        token = await self.login()
        async with self.sessions.begin() as session:
            await session.execute(update(users).values(disabled_at=now()))
        self.assertEqual((await self.client.get("/api/me", headers=self.headers(token))).status_code, 401)
        self.assertEqual((await self.client.post("/api/auth/login", json=self.credentials())).status_code, 401)

    async def test_personal_preferences_persist_are_isolated_and_replaceable(self):
        config_root = Path(__file__).resolve().parents[2] / "config"
        original = {path: path.read_bytes() for path in config_root.glob("*.yaml")}
        await self.register()
        bob = await self.register("bob")
        alice_token, bob_token = await self.login(), await self.login("bob")
        alice_headers, bob_headers = self.headers(alice_token), self.headers(bob_token)
        empty = {"default_task_type": None, "source_ids": None, "keyword": None, "notification_email": None}
        neutral = {"default_task_type": "agent", "source_ids": ["zhihu"], "keyword": {"include": [], "exclude": []}, "notification_email": None}
        self.assertEqual((await self.client.get("/api/me/preferences", headers=bob_headers)).json(), neutral)
        body = {"default_task_type": "workflow", "source_ids": ["rss-huggingface"],
                "keyword": {"include": ["agent -> AI"], "exclude": ["广告"]}, "notification_email": None}
        saved = await self.client.put("/api/me/preferences", json=body, headers=alice_headers)
        self.assertEqual(saved.status_code, 200, saved.text)
        self.assertEqual((await self.client.get("/api/me/preferences", headers=alice_headers)).json(), body)
        self.assertEqual((await self.client.get("/api/me/preferences", headers=bob_headers)).json(), neutral)
        self.assertEqual((await self.client.put("/api/me/preferences", json={"user_id": bob["id"]},
                                               headers=alice_headers)).status_code, 422)
        await self.client.put("/api/me/preferences", json={}, headers=alice_headers)
        self.assertEqual((await self.client.get("/api/me/preferences", headers=alice_headers)).json(), empty)
        async with self.sessions() as session:
            self.assertEqual((await session.execute(select(func.count()).select_from(user_preferences))).scalar_one(), 2)
        self.assertEqual({path: path.read_bytes() for path in original}, original)

    async def test_validation_does_not_echo_password_and_unknown_fields_are_rejected(self):
        password = "sensitive"
        response = await self.client.post("/api/auth/register", json={"username": "alice", "password": password})
        self.assertEqual(response.status_code, 422)
        self.assertNotIn(password, response.text)
        self.assertEqual((await self.client.post("/api/auth/register", json={**self.credentials(), "role": "admin"})).status_code, 422)
        self.assertEqual((await self.client.get("/api/me/preferences")).status_code, 401)

    async def test_account_migration_upgrade_downgrade_and_reupgrade(self):
        async with self.engine.begin() as connection:
            await connection.run_sync(metadata.drop_all)

            def migrate(sync):
                config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
                config.attributes["connection"] = sync
                command.upgrade(config, "head")
                sync.execute(select(users).limit(0))
                sync.execute(select(user_sessions).limit(0))
                sync.execute(select(user_preferences).limit(0))
                command.downgrade(config, "base")
                from sqlalchemy import inspect
                self.assertFalse(inspect(sync).has_table('users'))
                command.upgrade(config, "head")

            await connection.run_sync(migrate)
        await self.register()
        token = await self.login()
        self.assertEqual((await self.client.put("/api/me/preferences", json={}, headers=self.headers(token))).status_code, 200)
