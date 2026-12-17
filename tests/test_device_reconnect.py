"""Durable offline failures, reconnect replay and crashed-worker restart."""
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID
import httpx
from sqlalchemy import select
from src import local_worker
from src.service.device_diagnostics_service import ConnectionJournal
from src.start import LocalWorkerSupervisor
from src.db.tables import device_connection_events
from test_accounts import AccountDatabaseFixture


class JournalTests(unittest.TestCase):
    def test_persist_retry_counts_and_do_not_acknowledge_newer_failure(self):
        with TemporaryDirectory() as root:
            journal = ConnectionJournal(Path(root)/"device.json", "http://localhost:8000")
            journal.record("connect_error")
            sent = journal.pending()
            journal.record("connect_error")
            journal.acknowledge(sent)
            restored = ConnectionJournal(Path(root)/"device.json", "http://localhost:8000")
            self.assertEqual(restored.pending()[0]["attempts"], 2)
            restored.acknowledge(restored.pending())
            self.assertEqual(restored.pending(), [])
            self.assertNotEqual(journal.path, ConnectionJournal(Path(root)/"device.json", "https://other.example").path)

    def test_restart_crashed_child_but_not_clean_exit(self):
        with TemporaryDirectory() as root, patch("src.local_worker.credential_path", return_value=Path(root)/"device.json"), patch("src.start.time.monotonic", return_value=0) as clock:
            supervisor = LocalWorkerSupervisor("http://localhost:8000")
            crashed = Mock(returncode=7)
            crashed.poll.return_value = 7
            children = {"Local Worker": crashed}
            launch = Mock()
            supervisor.check(children, launch)
            self.assertEqual(children, {})
            self.assertEqual(supervisor.restart_at, 1)
            launch.assert_not_called()
            clock.return_value = 1
            supervisor.check(children, launch)
            launch.assert_called_once_with("Local Worker", "src.local_worker", "http://localhost:8000")
            self.assertEqual(supervisor.journal.pending()[0]["exit_code"], 7)
            clean = Mock(returncode=0)
            clean.poll.return_value = 0
            children["Local Worker"] = clean
            supervisor.check(children, launch)
            self.assertIsNone(supervisor.restart_at)


class ReplayTests(unittest.IsolatedAsyncioTestCase):
    async def test_direct_worker_recovers_unexpected_failure(self):
        with TemporaryDirectory() as root, patch("src.local_worker.credential_path", return_value=Path(root)/"device.json"), patch("src.local_worker.run", side_effect=[RuntimeError("private"), None]) as run, patch("src.local_worker.asyncio.sleep", new_callable=AsyncMock) as sleep:
            await local_worker.run_resilient("http://localhost:8000", open_browser=False)
            self.assertEqual(run.await_count, 2)
            sleep.assert_awaited_once_with(1)
            journal = ConnectionJournal(Path(root)/"device.json", "http://localhost:8000")
            self.assertEqual(journal.pending()[0]["reason"], "worker_crashed")
            self.assertNotIn("private", journal.path.read_text())

    async def test_network_failure_is_replayed_and_cleared_only_after_success(self):
        real_client = httpx.AsyncClient
        delivered = asyncio.Event()
        uploads = []
        calls = 0
        async def handler(request):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise httpx.ConnectError("private diagnostic must not be persisted", request=request)
            data = json.loads(request.content)
            if data.get("connection_events"):
                uploads.extend(data["connection_events"])
                delivered.set()
            return httpx.Response(200, json={})
        def client(**kwargs):
            return real_client(**kwargs, transport=httpx.MockTransport(handler))
        with TemporaryDirectory() as root, patch("src.local_worker.credential_path", return_value=Path(root)/"device.json"), patch("src.local_worker.httpx.AsyncClient", side_effect=client), patch("src.local_worker.log_exception_once", return_value=True):
            task = asyncio.create_task(local_worker._run_connected("http://localhost:8000", "test-token", None, ["http_collect"], "missing", False, True))
            try:
                await asyncio.wait_for(delivered.wait(), 2)
                await asyncio.sleep(0)
                journal = ConnectionJournal(Path(root)/"device.json", "http://localhost:8000")
                self.assertEqual(journal.pending(), [])
                self.assertEqual(uploads[0]["reason"], "connect_error")
                self.assertNotIn("private", json.dumps(uploads))
                self.assertNotIn("test-token", json.dumps(uploads))
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)


class ReplayDatabaseTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        # Exercise only the new migration in this fixture's isolated schema.
        import importlib.util
        from alembic.migration import MigrationContext
        from alembic.operations import Operations
        file = Path(__file__).resolve().parents[1] / "migrations/versions/20261216_31_device_connection_events.py"
        spec = importlib.util.spec_from_file_location("connection_events_migration", file)
        migration = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(migration)
        async with self.engine.begin() as connection:
            await connection.run_sync(lambda conn: device_connection_events.drop(conn))
            def upgrade(conn):
                with Operations.context(MigrationContext.configure(conn)):
                    migration.upgrade()
            await connection.run_sync(upgrade)

    async def test_replayed_events_are_idempotent_and_owned_by_authenticated_device(self):
        await self.register("alice")
        auth = self.headers(await self.login("alice"))
        first = (await self.client.post("/api/me/devices", headers=auth, json={"name": "one"})).json()
        second = (await self.client.post("/api/me/devices", headers=auth, json={"name": "two"})).json()
        with TemporaryDirectory() as root:
            journal = ConnectionJournal(Path(root)/"device.json", "http://localhost:8000")
            journal.record("timeout")
            event = journal.pending()[0]
        for attempts in (2, 1, 3):
            reply = await self.client.post("/api/device/exchange", headers=self.headers(first["token"]), json={"connection_events": [dict(event, attempts=attempts)]})
            self.assertEqual(reply.status_code, 200, reply.text)
        async with self.sessions() as session:
            rows = (await session.execute(select(device_connection_events))).mappings().all()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["attempts"], 3)
        self.assertEqual(rows[0]["device_id"], UUID(first["id"]))
        self.assertNotEqual(rows[0]["device_id"], UUID(second["id"]))
        bad = await self.client.post("/api/device/exchange", headers=self.headers(first["token"]), json={"connection_events": [dict(event, reason="secret-token")]})
        self.assertEqual(bad.status_code, 422)
