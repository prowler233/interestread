"""隔离库验证账户恢复、权限和管理操作，邮件使用本地替身。"""
import asyncio
from datetime import timedelta
from unittest.mock import patch

from sqlalchemy import select, update
from src.db.database import now
from src.db.tables import account_codes
from src.service import admin_service, recovery_service
from test_accounts import AccountDatabaseFixture


class AdminTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.admin_user = await self.register("admin")
        self.regular = await self.register("regular")
        self.headers_user = self.headers(await self.login("regular"))
        self.sent = self.enterContext(patch.object(recovery_service, "send_code"))

    async def test_local_test_login_requires_loopback_origin_flag_and_existing_admin(self):
        import os
        origin = "http://127.0.0.1:8000"
        headers = {"Origin": origin, "X-InterestRead": "web", "X-InterestRead-Admin": "test"}
        path = origin + "/api/auth/local-admin"
        self.enterContext(patch.dict(os.environ, IR_LOOPBACK_TEST_PORT="8000"))
        self.assertEqual((await self.client.post(path, headers=headers)).status_code, 404)
        self.settings.local_admin_test = True
        self.assertEqual((await self.client.post(path, headers=headers)).status_code, 409)
        await admin_service.set_role(self.sessions, "admin", True)
        for extra in [{"Origin": "https://example.org"}, {"X-Forwarded-For": "127.0.0.1"}, {"Host": "example.org"}]:
            self.assertEqual((await self.client.post(path, headers=headers | extra)).status_code, 404)
        self.assertEqual((await self.client.post(path, headers=headers)).status_code, 204)
        again = await self.client.post(path, headers=headers)
        self.assertEqual(again.status_code, 204)
        self.assertNotIn("set-cookie", again.headers)
        overview = origin + "/api/admin/overview"
        self.assertEqual((await self.client.get(overview, headers=headers)).status_code, 200)
        self.assertEqual((await self.client.get(origin + "/api/me/settings", headers=headers)).status_code, 401)
        self.settings.public_mode = True
        self.assertEqual((await self.client.post(path, headers=headers)).status_code, 404)
        self.assertEqual((await self.client.get(overview, headers=headers)).status_code, 401)
        self.assertNotIn("local_admin_test", (await self.client.get(origin + "/api/auth/options")).json())

    async def test_admin_grant_enforced_and_audited(self):
        before = self.headers(await self.login("admin"))
        overview = "/api/admin/overview"
        path = "/api/admin/users/" + self.regular["id"]
        for headers, status in [(before,403), (self.headers_user,403), (self.headers("shared-business-key"),401), ({},401)]:
            self.assertEqual((await self.client.get(overview, headers=headers)).status_code, status)
            self.assertEqual((await self.client.post(path+"/disable", headers=headers)).status_code, status)
        await admin_service.set_role(self.sessions,"admin",True)
        self.assertEqual((await self.client.get(overview, headers=before)).status_code,401)
        admin = self.headers(await self.login("admin"))
        self.assertEqual((await self.client.post(path+"/recovery",headers=admin)).status_code,409)
        await self.bind()
        self.assertEqual((await self.client.post(path+"/recovery",headers=admin)).status_code,204)
        self.assertEqual(self.sent.call_args.args[2], "reset")
        self.assertEqual((await self.client.post("/api/admin/users/"+self.admin_user["id"]+"/disable",headers=admin)).status_code,403)
        self.assertEqual((await self.client.post(path+"/quota",headers=admin,
            json={"active_limit":1,"daily_limit":2})).status_code,204)
        usage = (await self.client.get("/api/me/usage",headers=self.headers_user)).json()
        self.assertEqual((usage["active_limit"],usage["daily_limit"]),(1,2))
        for action in ("disable","enable","logout"):
            self.assertEqual((await self.client.post(path+"/"+action,headers=admin)).status_code,204)
            if action=="disable":
                self.assertEqual((await self.client.post("/api/auth/login",json=self.credentials("regular"))).status_code,401)
        self.assertEqual((await self.client.get("/api/me",headers=self.headers_user)).status_code,401)
        for enabled in (False,True):
            self.assertEqual((await self.client.put("/api/admin/registration",headers=admin,json={"enabled":enabled})).status_code,200)
            self.assertEqual((await self.client.post("/api/auth/register",json=self.credentials("extra"))).status_code,201 if enabled else 403)
        result = await self.client.get(overview,headers=admin)
        self.assertEqual(result.json()["accounts"],3)
        self.assertEqual(result.json()["audit"][0]["action"],"open")
        for field in ("password_hash","recovery_email","token_hash","encrypted_key","config_snapshot"):
            self.assertNotIn(field,result.text)
        await admin_service.set_role(self.sessions,"admin",False)
        self.assertEqual((await self.client.get(overview,headers=admin)).status_code,401)

    async def bind(self):
        body = {"email":"fixture@example.org","current_password":self.credentials()["password"]}
        path="/api/me/recovery-email"
        self.assertEqual((await self.client.post(path,headers=self.headers_user,json=body)).status_code,202)
        code = self.sent.call_args.args[1]
        self.assertEqual((await self.client.post(path+"/verify",headers=self.headers_user,json={"code":code})).status_code,204)

    async def test_verified_recovery_single_use_and_isolation(self):
        forgot = "/api/auth/forgot-password"
        reset = "/api/auth/reset-password"
        await self.client.put("/api/me/preferences",headers=self.headers_user,json={"notification_email":"fake@example.org"})
        await self.client.post(forgot,json={"username":"regular"})
        self.sent.assert_not_called()
        await self.bind()
        response = await self.client.post(forgot,json={"username":"regular"})
        self.assertEqual(response.json(), (await self.client.post(forgot,json={"username":"missing"})).json())
        email,code,purpose = self.sent.call_args.args
        self.assertEqual((email,purpose),("fixture@example.org","reset"))
        self.assertNotIn(code,response.text)
        async with self.sessions() as session:
            self.assertNotEqual(await session.scalar(select(account_codes.c.digest)),code)
        body={"username":"regular","code":code,"new_password":"new test password"}
        self.assertEqual((await self.client.post(reset,json={**body,"username":"admin"})).status_code,400)
        replies=await asyncio.gather(*(self.client.post(reset,json=body) for _ in range(2)))
        self.assertEqual(sorted(r.status_code for r in replies),[204,400])
        self.assertEqual((await self.client.get("/api/me",headers=self.headers_user)).status_code,401)
        self.assertEqual((await self.client.post("/api/auth/login",json={"username":"regular","password":body["new_password"]})).status_code,200)

    async def test_mail_failure_and_expired_code(self):
        self.sent.side_effect = OSError("secret")
        failed=await self.client.post("/api/me/recovery-email",headers=self.headers_user,
            json={"email":"fixture@example.org","current_password":self.credentials()["password"]})
        self.assertEqual(failed.status_code,503)
        self.assertNotIn("secret",failed.text)
        self.sent.side_effect=None
        await self.bind()
        await self.client.post("/api/auth/forgot-password",json={"username":"regular"})
        async with self.sessions.begin() as session:
            await session.execute(update(account_codes).values(expires_at=now()-timedelta(minutes=1)))
        resp=await self.client.post("/api/auth/reset-password",json={"username":"regular",
            "code":self.sent.call_args.args[1],"new_password":"new test password"})
        self.assertEqual(resp.status_code,400)
