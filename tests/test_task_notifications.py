"""任务终态通知的真实数据库触发器与模拟邮件发送。"""
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import select, update

from src.db.database import now
from src.db.tables import processing_runs, run_notification_outbox
from src.service.notification_service import deliver_one
from src.service.run_service import begin_run, cancel_run, mark_terminated, pause_run, submit_run
from test_accounts import AccountDatabaseFixture


class TaskNotificationsTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        migration = import_module("migrations.versions.20261216_34_task_notifications")

        def apply_migration(connection):
            # 公共 fixture 通过 metadata 创建表；这里重建通知表以验证实际迁移和触发器。
            run_notification_outbox.drop(connection)
            with Operations.context(MigrationContext.configure(connection)):
                migration.upgrade()

        async with self.engine.begin() as connection:
            await connection.run_sync(apply_migration)
        self.owner = UUID((await self.register())["id"])
        self.headers_owner = self.headers(await self.login())
        self.mail = SimpleNamespace(smtp_from_email="no-reply@example.org")

    async def preferences(self, email):
        response = await self.client.put("/api/me/preferences", headers=self.headers_owner,
                                         json={"notification_email": email})
        self.assertEqual(response.status_code, 200, response.text)

    async def rows(self):
        async with self.sessions() as session:
            return (await session.execute(select(run_notification_outbox))).mappings().all()

    async def complete(self, task_type, status, owner_id):
        snapshot = {"execution": {"task_type": task_type, "resolved_mode": task_type}}
        run_id = await submit_run(self.sessions, snapshot, owner_id=owner_id)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        await mark_terminated(self.sessions, run_id, version, status)
        return run_id

    async def test_both_task_types_notify_only_their_owner_for_terminal_events(self):
        await self.preferences("notices@example.org")
        self.assertEqual(await self.rows(), [])
        other_owner = UUID((await self.register("other"))["id"])
        await self.complete("agent", "success", other_owner)

        pending = await submit_run(self.sessions, {}, owner_id=self.owner)
        await pause_run(self.sessions, pending, owner_id=self.owner)
        self.assertEqual(await self.rows(), [])
        await cancel_run(self.sessions, pending, owner_id=self.owner)
        workflow = await self.complete("workflow", "success", self.owner)
        agent = await self.complete("agent", "partial", self.owner)
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == workflow)
                                  .values(status="success"))
        self.assertEqual({row["run_id"] for row in await self.rows()}, {workflow, agent, pending})

        with patch("src.service.notification_service.send_message") as send:
            while await deliver_one(self.sessions, self.mail):
                pass
        self.assertEqual(send.call_count, 3)
        messages = [call.args[1] for call in send.call_args_list]
        self.assertEqual({str(m["Subject"]) for m in messages},
            {"InterestRead · Workflow 采集已完成", "InterestRead · AI 调查部分完成", "InterestRead · Workflow 采集已取消"})
        self.assertTrue(all(str(message["To"]) == "notices@example.org" for message in messages))
        self.assertEqual(await self.rows(), [])

    async def test_smtp_failure_retries_and_clearing_preference_stops_delivery(self):
        await self.preferences("notices@example.org")
        run_id = await self.complete("workflow", "failed", self.owner)
        with patch("src.service.notification_service.send_message", side_effect=TimeoutError) as send:
            self.assertTrue(await deliver_one(self.sessions, self.mail))
            self.assertFalse(await deliver_one(self.sessions, self.mail))
            send.assert_called_once()
        row, = await self.rows()
        self.assertEqual((row["run_id"], row["attempts"]), (run_id, 1))

        async with self.sessions.begin() as session:
            await session.execute(update(run_notification_outbox).values(available_at=now()))
        await self.preferences(None)
        with patch("src.service.notification_service.send_message") as send:
            self.assertTrue(await deliver_one(self.sessions, self.mail))
            send.assert_not_called()
        self.assertEqual(await self.rows(), [])
