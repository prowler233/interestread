"""个人来源只允许本机 OpenCLI search 能力；非搜索命令与其他渠道不由个人设置暴露。"""
from uuid import UUID

from tests.accounts.test_accounts import AccountDatabaseFixture


class PersonalSourceTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.register()
        await self.register("bob")
        self.a = self.headers(await self.login())
        self.b = self.headers(await self.login("bob"))

    async def settings_for(self, headers):
        response = await self.client.get("/api/me/settings", headers=headers)
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    async def test_settings_only_expose_authorized_opencli_search_sources(self):
        settings = await self.settings_for(self.a)
        self.assertIn("zhihu", {source["id"] for source in settings["sources"] if source["channel"] == "newsnow"})
        self.assertIn("rss-huggingface", {source["id"] for source in settings["sources"] if source["channel"] == "feed"})
        self.assertEqual(settings["effective"]["source_ids"], ["zhihu"])
        device = (await self.client.post("/api/me/devices", headers=self.a,
                                          json={"name": "本机"})).json()
        auth = self.headers(device["token"])
        path = "/api/me/devices/" + device["id"]
        keys = ["http_collect", "bilibili search", "weibo hot", "bilibili ranking"]
        synced = await self.client.post("/api/device/exchange", headers=auth, json={
            "capabilities": keys,
            "login_status": {"http_collect": "public", "bilibili search": "logged_in",
                             "weibo hot": "logged_in", "bilibili ranking": "logged_in"},
            "bridge": "connected",
        })
        self.assertEqual(synced.status_code, 200, synced.text)
        rejected = await self.client.put(path, headers=self.a, json={"authorized": keys})
        self.assertEqual(rejected.status_code, 422)
        granted = await self.client.put(path, headers=self.a,
                                        json={"authorized": ["http_collect", "bilibili search"]})
        self.assertEqual(granted.status_code, 204, granted.text)
        settings = await self.settings_for(self.a)
        opencli = [source for source in settings["sources"] if source["channel"] == "opencli"]
        self.assertEqual(len(opencli), 1)
        sid = "device-" + UUID(device["id"]).hex + "-bilibili.search"
        self.assertEqual(opencli[0]["id"], sid)
        self.assertEqual(opencli[0]["name"], "bilibili search")
        self.assertTrue(opencli[0]["available"])
        self.assertTrue(any(source["channel"] == "newsnow" for source in settings["sources"]))
        self.assertTrue(any(source["channel"] == "feed" for source in settings["sources"]))
        saved = await self.client.put("/api/me/preferences", headers=self.a, json={"source_ids": [sid]})
        self.assertEqual(saved.status_code, 200, saved.text)
        settings = await self.settings_for(self.a)
        self.assertEqual(settings["effective"]["source_ids"], [sid])
        self.assertTrue(next(source for source in settings["sources"] if source["id"] == sid)["selected"])
        other = await self.settings_for(self.b)
        self.assertEqual(other["effective"]["source_ids"], ["zhihu"])
        self.assertFalse(any(source["channel"] == "opencli" for source in other["sources"]))
