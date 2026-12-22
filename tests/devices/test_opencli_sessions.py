"""用模拟命令和虚拟等待验证站点串行、故障恢复及任务隔离。"""
import asyncio
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, call, patch
from uuid import UUID, uuid4
from datetime import timedelta

import httpx

from config.filter_settings import FilterSettings
from src.runtime import local_worker
from src.sources.errors import OpenCliAuthError, OpenCliCommandUnavailable, OpenCliError
from src.devices import opencli
from src.devices.service import _platform_result
from src.workflow.scheduling import PollingController
from tests.accounts.test_accounts import AccountDatabaseFixture


class OpenCLISessionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.runner = AsyncMock()
        self.probe = AsyncMock(return_value="connected")
        self.refresh = AsyncMock()
        self.sessions = opencli.OpenCLISessions(run_cli=self.runner, probe_bridge=self.probe,
                                                refresh_platform=self.refresh)

    async def test_same_site_serializes_commands_while_other_sites_run(self):
        started, release, other_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
        second = AsyncMock(return_value="second")

        async def first():
            started.set()
            await release.wait()
            return "first"

        async def other():
            self.assertFalse(release.is_set())
            other_started.set()
            return "other"

        async with asyncio.TaskGroup() as group:
            one = group.create_task(self.sessions.execute("reddit search", "run-1", first))
            await asyncio.wait_for(started.wait(), 1)
            two = group.create_task(self.sessions.execute("reddit top", "run-2", second))
            three = group.create_task(self.sessions.execute("twitter search", "run-1", other))
            await asyncio.wait_for(other_started.wait(), 1)
            second.assert_not_awaited()
            release.set()
        self.assertEqual([one.result(), two.result(), three.result()], ["first", "second", "other"])

    async def test_bridge_waits_twice_and_retries_only_after_recovery(self):
        operation = AsyncMock(side_effect=[OpenCliError("BROWSER_CONNECT: extension disconnected"), ["ok"]])
        self.probe.side_effect = ["disconnected", "connected"]
        with patch.object(opencli.asyncio, "sleep", new_callable=AsyncMock) as sleep, \
             patch.object(opencli, "reset_site_session", new_callable=AsyncMock) as reset:
            self.assertEqual(await self.sessions.execute("reddit search", "run-1", operation), ["ok"])
        self.assertEqual(sleep.await_args_list, [call(10), call(10)])
        self.assertEqual(operation.await_count, 2)
        reset.assert_not_awaited()
        self.refresh.assert_not_awaited()
        self.runner.assert_not_awaited()

    async def test_unrecovered_bridge_disables_only_this_source_in_this_run(self):
        operation = AsyncMock(side_effect=OpenCliError("BROWSER_CONNECT"))
        self.probe.return_value = "disconnected"
        with patch.object(opencli.asyncio, "sleep", new_callable=AsyncMock) as sleep:
            with self.assertRaises(opencli.OpenCliConnectionUnavailable):
                await self.sessions.execute("reddit search", "run-1", operation)
            with self.assertRaises(opencli.OpenCliConnectionUnavailable):
                await self.sessions.execute("reddit search", "run-1", operation)
        self.assertEqual(operation.await_count, 1)
        self.assertEqual(sleep.await_args_list, [call(10), call(10)])
        healthy = AsyncMock(return_value="ok")
        self.assertEqual(await self.sessions.execute("reddit search", "run-2", healthy), "ok")
        self.assertEqual(await self.sessions.execute("reddit top", "run-1", healthy), "ok")

    async def test_repeated_bridge_command_failure_has_a_finite_retry_budget(self):
        operation = AsyncMock(side_effect=OpenCliError("BROWSER_CONNECT"))
        with patch.object(opencli.asyncio, "sleep", new_callable=AsyncMock) as sleep:
            with self.assertRaises(opencli.OpenCliConnectionUnavailable):
                await self.sessions.execute("reddit search", "run-1", operation)
        self.assertEqual(operation.await_count, 3)
        self.assertEqual(sleep.await_args_list, [call(10), call(10)])

    async def test_tab_failure_rebuilds_only_the_site_and_retries_once(self):
        operation = AsyncMock(side_effect=[OpenCliError("COMMAND_EXEC: Detached while handling command"), "ok"])
        with patch.object(opencli, "reset_site_session", new_callable=AsyncMock) as reset:
            self.assertEqual(await self.sessions.execute("reddit search", "run-1", operation), "ok")
        reset.assert_awaited_once_with(self.runner, "reddit")
        self.probe.assert_not_awaited()
        self.refresh.assert_not_awaited()

    async def test_bridge_disconnect_during_tab_reset_switches_to_waiting(self):
        operation = AsyncMock(side_effect=[OpenCliError("Target closed"), "ok"])
        self.runner.side_effect = OpenCliError("BROWSER_CONNECT")
        with patch.object(opencli.asyncio, "sleep", new_callable=AsyncMock) as sleep:
            self.assertEqual(await self.sessions.execute("reddit search", "run-1", operation), "ok")
        sleep.assert_awaited_once_with(10)
        self.probe.assert_awaited_once()
        self.refresh.assert_not_awaited()

    async def test_platform_error_updates_platform_without_rebuilding_or_doctor(self):
        error = OpenCliAuthError("login required")
        operation = AsyncMock(side_effect=error)
        with patch.object(opencli, "reset_site_session", new_callable=AsyncMock) as reset, \
             patch.object(opencli.asyncio, "sleep", new_callable=AsyncMock) as sleep:
            with self.assertRaises(OpenCliAuthError):
                await self.sessions.execute("reddit search", "run-1", operation)
        self.refresh.assert_awaited_once_with("reddit search", error)
        self.probe.assert_not_awaited()
        reset.assert_not_awaited()
        sleep.assert_not_awaited()

    async def test_reset_releases_only_matching_adapter_session(self):
        self.runner.return_value = json.dumps({"ok": True, "data": {"sessions": [
            {"surface": "adapter", "session": "site:reddit", "contextId": "profile-1"},
            {"surface": "adapter", "session": "site:twitter", "contextId": "profile-1"},
        ]}})
        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(200, json={"ok": True})

        real_client = httpx.AsyncClient
        with patch.object(opencli.httpx, "AsyncClient", side_effect=lambda **kwargs: real_client(
                **kwargs, transport=httpx.MockTransport(handler))):
            await opencli.reset_site_session(self.runner, "reddit")
        command = json.loads(requests[0].content)
        self.assertEqual((command["surface"], command["session"], command["contextId"]),
                         ("adapter", "site:reddit", "profile-1"))
        self.assertEqual(command["action"], "close-window")
        self.assertNotIn("Authorization", requests[0].headers)

    async def test_bridge_recovery_check_only_reads_status_without_doctor_or_commands(self):
        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(200, json={"extensionConnected": True})

        real_client = httpx.AsyncClient
        with patch.object(opencli.httpx, "AsyncClient", side_effect=lambda **kwargs: real_client(
                **kwargs, transport=httpx.MockTransport(handler))):
            self.assertEqual(await opencli.read_bridge_connection(), "connected")
        self.assertEqual([(request.method, request.url.path) for request in requests], [("GET", "/status")])

    def test_error_scopes_do_not_treat_platform_network_errors_as_bridge_errors(self):
        self.assertEqual(opencli.error_scope(OpenCliError("COMMAND_EXEC: Target closed")), "tab")
        self.assertEqual(opencli.error_scope(OpenCliError("BROWSER_CONNECT")), "bridge")
        self.assertEqual(opencli.error_scope(OpenCliError("Xueqiu page request failed (network, CSP or timeout)")), "platform")

    def test_terminal_connection_failure_is_preserved_through_device_response_and_polling_state(self):
        with self.assertRaises(opencli.OpenCliConnectionUnavailable):
            _platform_result({"ok": False, "error_type": "OpenCliConnectionUnavailable"})
        settings = FilterSettings(keyword={"topics": [{"id": str(uuid4()), "title": "科技",
            "sections": [{"id": str(uuid4()), "title": "智能体", "keywords": ["a", "b"]}]}]})
        controller = PollingController(settings, 10)
        controller.record_failure("source", {"error_type": "OpenCliConnectionUnavailable"})
        restored = PollingController(settings, 10, controller.export_state())
        coordinator = SimpleNamespace(tag_kept={}, keyword_kept={}, keyword_key=lambda source, word: word)
        self.assertEqual(restored.plan_source("source", coordinator), [])


class DeviceTokenTests(unittest.IsolatedAsyncioTestCase):
    async def test_worker_slots_use_device_token_and_run_different_sites_concurrently(self):
        from config.crawl_settings import CrawlSettings

        started, release, parallel, completed = (asyncio.Event() for _ in range(4))
        jobs = [{"job_id": str(uuid4()), "claim": str(uuid4()), "run_id": str(uuid4()),
                 "execution_version": 1, "capability": key, "query": "topic", "limit": 5}
                for key in ("reddit search", "twitter search")]
        allowed = [job["capability"] for job in jobs]
        executed = []
        returned = []

        async def handler(request):
            self.assertEqual(request.headers["Authorization"], "Bearer worker-device-token")
            data = json.loads(request.content)
            if data.get("job_id"):
                returned.append(data)
                if len(returned) == 2:
                    completed.set()
                return httpx.Response(200, json={"accepted": True})
            if data.get("claim_scope") == "platform" and jobs:
                return httpx.Response(200, json=jobs.pop(0))
            return httpx.Response(200, json={})

        async def execute(settings, keys, job, **kwargs):
            key = job["capability"]
            executed.append(key)
            if key == "reddit search":
                started.set()
                await release.wait()
            else:
                await started.wait()
                self.assertFalse(release.is_set())
                parallel.set()
            return []

        real_client = httpx.AsyncClient
        with TemporaryDirectory() as folder, \
             patch.object(local_worker, "credential_path", return_value=Path(folder) / "device.json"), \
             patch.object(local_worker.httpx, "AsyncClient", side_effect=lambda **kwargs: real_client(
                 **kwargs, transport=httpx.MockTransport(handler))), \
             patch.object(local_worker, "login_states", new=AsyncMock(return_value={key: "public" for key in allowed})), \
             patch.object(local_worker, "bridge_status", new=AsyncMock(return_value="connected")), \
             patch.object(local_worker, "execute", side_effect=execute):
            task = asyncio.create_task(local_worker._run_connected(
                "http://localhost:8000", "worker-device-token", CrawlSettings.model_construct(),
                allowed, "connected", True, True))
            try:
                await asyncio.wait_for(parallel.wait(), 2)
                release.set()
                await asyncio.wait_for(completed.wait(), 2)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_connection_failure_on_browser_url_read_does_not_fall_back_to_http(self):
        sessions = SimpleNamespace(execute=AsyncMock(side_effect=opencli.OpenCliConnectionUnavailable))
        with patch.object(local_worker, "validate_public_url"), \
             patch.object(local_worker, "fetch_url_page", new_callable=AsyncMock) as fallback:
            with self.assertRaises(opencli.OpenCliConnectionUnavailable):
                await local_worker.fetch_url("https://reddit.com/r/test", authorized=["reddit search"],
                                             sessions=sessions, run_id="run-1")
        fallback.assert_not_awaited()

    async def test_explicit_device_token_is_used_without_account_pairing(self):
        with TemporaryDirectory() as folder, \
             patch.dict(os.environ, {"INTERESTREAD_DEVICE_TOKEN": "separate-device-token"}), \
             patch.object(local_worker, "credential_path", return_value=Path(folder) / "device.json"), \
             patch.object(local_worker, "find_cli", return_value=None), \
             patch.object(local_worker, "pair_device", new_callable=AsyncMock) as pair, \
             patch.object(local_worker, "_run_connected", new_callable=AsyncMock) as connected:
            await local_worker.run("http://localhost:8000", open_browser=False)
        self.assertEqual(connected.await_args.args[1], "separate-device-token")
        pair.assert_not_awaited()

    async def test_invalid_explicit_device_token_does_not_fall_back_to_pairing_or_retry_forever(self):
        with TemporaryDirectory() as folder, \
             patch.dict(os.environ, {"INTERESTREAD_DEVICE_TOKEN": "revoked-token"}), \
             patch.object(local_worker, "credential_path", return_value=Path(folder) / "device.json"), \
             patch.object(local_worker, "find_cli", return_value=None), \
             patch.object(local_worker, "pair_device", new_callable=AsyncMock) as pair, \
             patch.object(local_worker, "_run_connected", side_effect=local_worker.DeviceTokenInvalid):
            with self.assertRaises(local_worker.DeviceTokenInvalid):
                await local_worker.run_resilient("http://localhost:8000", open_browser=False)
        pair.assert_not_awaited()


class DeviceSiteClaimTests(AccountDatabaseFixture):
    async def test_claims_serialize_each_device_site_and_ignore_cancelled_runs(self):
        from sqlalchemy import insert, update
        from src.db.database import now
        from src.db.tables import device_jobs, processing_runs
        from config.crawl_settings import CrawlSettings

        owner = UUID((await self.register())["id"])
        web_headers = self.headers(await self.login())
        device = (await self.client.post("/api/me/devices", headers=web_headers,
                                         json={"name": "Test device"})).json()
        device_id = UUID(device["id"])
        headers = self.headers(device["token"])
        capabilities = ["reddit search", "twitter search"]
        await self.client.post("/api/device/exchange", headers=headers, json={
            "capabilities": capabilities, "login_status": {key: "logged_in" for key in capabilities},
            "bridge": "connected"})
        response = await self.client.put(f"/api/me/devices/{device_id}", headers=web_headers,
                                         json={"authorized": capabilities})
        self.assertEqual(response.status_code, 204, response.text)

        run, later_run = uuid4(), uuid4()
        stamp = now()
        async with self.sessions.begin() as session:
            for uid in (run, later_run):
                await session.execute(insert(processing_runs).values(
                    id=uid, owner_id=owner, status="running", execution_version=1,
                    lease_expires_at=stamp + timedelta(minutes=10), started_at=stamp,
                    config_snapshot={}, summary={}))
            for index, key in enumerate(capabilities):
                await session.execute(insert(device_jobs).values(
                    id=uuid4(), device_id=device_id, run_id=run, version=1, key=str(index),
                    capability=key, query="topic", item_limit=5,
                    expires_at=stamp + timedelta(minutes=5, seconds=index)))

        async def claim():
            reply = await self.client.post("/api/device/exchange", headers=headers, json={"claim_scope": "platform"})
            self.assertEqual(reply.status_code, 200, reply.text)
            return reply.json()

        with patch("src.devices.service.CrawlSettings.load", return_value=CrawlSettings(_env_file=None)):
            first, second = await asyncio.gather(claim(), claim())
            self.assertEqual({first["capability"], second["capability"]}, {"reddit search", "twitter search"})
            self.assertEqual(await claim(), {})
            # 取消的父任务不再占用站点，旧 claim 即使尚未到期也不能阻塞新任务。
            async with self.sessions.begin() as session:
                await session.execute(update(processing_runs).where(processing_runs.c.id == run).values(status="cancelled"))
                await session.execute(insert(device_jobs).values(
                    id=uuid4(), device_id=device_id, run_id=later_run, version=1, key="new",
                    capability="reddit search", query="other", item_limit=5,
                    expires_at=stamp + timedelta(minutes=6)))
            next_job = await claim()
            self.assertEqual(next_job["run_id"], str(later_run))
            self.assertEqual(next_job["capability"], "reddit search")
        denied = await self.client.post("/api/device/exchange", headers=web_headers, json={})
        self.assertEqual(denied.status_code, 401)

