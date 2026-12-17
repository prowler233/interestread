"""验证网页会话设备配对、持久身份、历史重复设备合并与统一来源状态。"""
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import os
from unittest import TestCase
from unittest.mock import patch
from uuid import UUID

from sqlalchemy import select, update

from test_accounts import AccountDatabaseFixture
from src.db.database import now
from src.db.tables import user_devices


class DevicePairingTests(AccountDatabaseFixture):
    async def pair(self, headers, client_id="ir-test-client-0001", name="电脑"):
        started = await self.client.post("/api/device/pair/start", json={
            "client_id": client_id, "name": name})
        self.assertEqual(started.status_code, 201, started.text)
        data = started.json()
        approved = await self.client.post("/api/device/pair/approve", json={
            "request_id": data["request_id"], "secret": data["secret"]}, headers=headers)
        self.assertEqual(approved.status_code, 200, approved.text)
        claimed = await self.client.post("/api/device/pair/claim", json={
            "request_id": data["request_id"], "secret": data["secret"]})
        self.assertEqual(claimed.status_code, 200, claimed.text)
        return data, claimed.json()

    async def test_browser_session_pairing_reuses_persistent_client_identity(self):
        await self.register()
        headers = self.headers(await self.login())
        started = await self.client.post("/api/device/pair/start", json={
            "client_id": "ir-stable-client-1", "name": "本机自动名称"})
        self.assertEqual(started.status_code, 201)
        data = started.json()
        pending = await self.client.post("/api/device/pair/claim", json={
            "request_id": data["request_id"], "secret": data["secret"]})
        self.assertEqual(pending.status_code, 425)
        wrong = await self.client.post("/api/device/pair/approve", json={
            "request_id": data["request_id"], "secret": "x" * 24}, headers=headers)
        self.assertEqual(wrong.status_code, 400)
        approved = await self.client.post("/api/device/pair/approve", json={
            "request_id": data["request_id"], "secret": data["secret"]}, headers=headers)
        self.assertEqual(approved.status_code, 200)
        claimed = await self.client.post("/api/device/pair/claim", json={
            "request_id": data["request_id"], "secret": data["secret"]})
        self.assertEqual(claimed.status_code, 200)
        device = claimed.json()
        auth = self.headers(device["token"])
        reused = await self.client.post("/api/device/pair/claim", json={
            "request_id": data["request_id"], "secret": data["secret"]})
        self.assertEqual(reused.status_code, 400)
        synced = await self.client.post("/api/device/exchange", headers=auth, json={
            "capabilities": ["http_collect", "zhihu hot", "weibo search"],
            "login_status": {"http_collect": "public", "zhihu hot": "logged_in",
                             "weibo search": "not_logged_in"},
            "bridge": "connected"})
        self.assertEqual(synced.status_code, 200, synced.text)
        settings = (await self.client.get("/api/me/settings", headers=headers)).json()
        self.assertEqual(len(settings["devices"]), 1)
        self.assertEqual(set(settings["devices"][0]["authorized"]),
                         {"http_collect", "zhihu hot", "weibo search"})
        by_id = {row["id"]: row for row in settings["sources"]}
        zhihu = "device-" + UUID(device["device_id"]).hex + "-zhihu.hot"
        weibo = "device-" + UUID(device["device_id"]).hex + "-weibo.search"
        self.assertEqual(by_id[zhihu]["name"], "zhihu hot")
        self.assertNotIn("本机自动名称", by_id[zhihu]["name"])
        self.assertTrue(by_id[zhihu]["available"])
        self.assertTrue(by_id["zhihu"]["available"])
        self.assertTrue(by_id[weibo]["available"])
        self.assertEqual(by_id[weibo]["login_status"], "not_logged_in")
        self.assertIsNone(by_id[weibo]["unavailable_reason"])
        saved = await self.client.put("/api/me/preferences", headers=headers,
                                      json={"source_ids": [zhihu]})
        self.assertEqual(saved.status_code, 200, saved.text)
        async with self.sessions.begin() as session:
            await session.execute(update(user_devices).where(
                user_devices.c.id == UUID(device["device_id"])).values(
                    seen_at=now() - timedelta(minutes=10),
                    checked_at=now() - timedelta(minutes=10)))
        offline = (await self.client.get("/api/me/settings", headers=headers)).json()
        offline_source = next(row for row in offline["sources"] if row["id"] == zhihu)
        self.assertFalse(offline_source["available"])
        self.assertEqual(offline_source["unavailable_reason"], "connection_failed")
        self.assertIn(zhihu, offline["effective"]["source_ids"])
        keep = await self.client.put("/api/me/preferences", headers=headers,
                                     json={"source_ids": [zhihu]})
        self.assertEqual(keep.status_code, 200, keep.text)
        async with self.sessions.begin() as session:
            await session.execute(update(user_devices).where(
                user_devices.c.id == UUID(device["device_id"])).values(
                    seen_at=now(), checked_at=now()))
        restored = (await self.client.get("/api/me/settings", headers=headers)).json()
        restored_source = next(row for row in restored["sources"] if row["id"] == zhihu)
        self.assertTrue(restored_source["available"])
        # 同一本地 client_id 重新配对只轮换凭证，不产生新的设备或来源 ID。
        _, again = await self.pair(headers, "ir-stable-client-1", "本机自动名称")
        self.assertEqual(again["device_id"], device["device_id"])
        self.assertNotEqual(again["token"], device["token"])
        self.assertEqual((await self.client.post("/api/device/exchange", headers=auth,
                                                  json={})).status_code, 401)
        async with self.sessions() as session:
            count = len((await session.scalars(select(user_devices.c.id))).all())
        self.assertEqual(count, 1)
        self.assertEqual((await self.client.put("/api/me/preferences", headers=headers,
                                                 json={"source_ids": [zhihu]})).status_code, 200)

    async def test_pairing_adopts_and_merges_duplicate_legacy_devices(self):
        await self.register()
        headers = self.headers(await self.login())
        first = (await self.client.post("/api/me/devices", headers=headers,
                                        json={"name": "同名设备"})).json()
        second = (await self.client.post("/api/me/devices", headers=headers,
                                         json={"name": "同名设备"})).json()
        for device in (first, second):
            auth = self.headers(device["token"])
            await self.client.post("/api/device/exchange", headers=auth, json={
                "capabilities": ["zhihu hot"], "login_status": {"zhihu hot": "logged_in"}})
            granted = await self.client.put("/api/me/devices/" + device["id"], headers=headers,
                                            json={"authorized": ["zhihu hot"]})
            self.assertEqual(granted.status_code, 204, granted.text)
        first_source = "device-" + UUID(first["id"]).hex + "-zhihu.hot"
        second_source = "device-" + UUID(second["id"]).hex + "-zhihu.hot"
        saved = await self.client.put("/api/me/preferences", headers=headers,
                                      json={"source_ids": [first_source]})
        self.assertEqual(saved.status_code, 200, saved.text)
        _, paired = await self.pair(headers, "ir-new-client-0002", "同名设备")
        self.assertIn(paired["device_id"], (first["id"], second["id"]))
        keeper_source = "device-" + UUID(paired["device_id"]).hex + "-zhihu.hot"
        async with self.sessions() as session:
            ids = (await session.scalars(select(user_devices.c.id))).all()
        self.assertEqual(len(ids), 1)
        settings = (await self.client.get("/api/me/settings", headers=headers)).json()
        self.assertEqual(settings["effective"]["source_ids"], [keeper_source])
        row = next(s for s in settings["sources"] if s["id"] == keeper_source)
        self.assertIn("zhihu hot", row["name"])
        self.assertTrue(row["authorized"])


class LocalCredentialTests(TestCase):
    def test_identity_is_persistent_and_credential_file_is_private(self):
        from src import local_worker
        with TemporaryDirectory() as root:
            path = Path(root) / "config" / "device.json"
            identity = local_worker.load_device_identity(path)
            saved = local_worker.save_device_identity(identity)
            self.assertEqual(saved, path)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(path.parent.stat().st_mode & 0o777, 0o700)
            identity.update(token="private-token", device_id="00000000-0000-0000-0000-000000000001",
                            server="http://127.0.0.1:8000")
            local_worker.save_device_identity(identity)
            again = local_worker.load_device_identity(path)
            self.assertEqual(again["client_id"], identity["client_id"])
            self.assertEqual(again["token"], "private-token")
            self.assertEqual(again["server"], "http://127.0.0.1:8000")
