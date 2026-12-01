"""在隔离的数据库模式中测试资讯查找方式的选择、请求校验和持久化。"""
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from config.api_settings import APISettings
from config.connect_settings import DatabaseSettings
from config.crawl_settings import CrawlSettings, NewsNowSettings, PlatformSettings, RAJSettings, RAJSource
from config.filter_settings import FilterSettings, KeywordSettings
from config.task_settings import TaskSettings
from src.db.tables import metadata, processing_runs, task_outbox
from src.main import create_app
from src.schemas import RunCreate
from src.service.extraction_service import prepare_run
from src.service.run_service import begin_run, mark_terminated, require_run, submit_run
from src.worker import execute_run


def client_for(sessions):
    app = create_app(session_factory=sessions, api_settings=APISettings(auth_enabled=False))
    app.state.sessions = sessions
    app.state.api_settings = APISettings(auth_enabled=False)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


class ModeAdmissionTests(unittest.IsolatedAsyncioTestCase):
    def test_retired_ai_filter_parameters_are_rejected(self):
        for values in ({"filter_mode": "ai"}, {"filter_mode": "keyword"},
                       {"ai_concurrency": 2}, {"ai_batch_size": 12}):
            with self.subTest(values=values), self.assertRaises(ValueError):
                RunCreate(**values)

    def test_file_default_environment_override_and_no_file_mutation(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            path = Path(directory) / "task.yaml"
            path.write_text("default_task_type: workflow\n", encoding="utf-8")
            original = path.read_bytes()
            self.assertEqual(TaskSettings.load(path).default_task_type, "workflow")
            with patch.dict(os.environ, {"TASK_DEFAULT_TASK_TYPE": "agent"}):
                self.assertEqual(TaskSettings.load(path).default_task_type, "agent")
            self.assertEqual(path.read_bytes(), original)
            path.write_text("default_task_type: auto\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                TaskSettings.load(path)

    async def test_mode_choices_and_agent_admission(self):
        schema = create_app(session_factory=object()).openapi()
        field = schema["components"]["schemas"]["RunCreate"]["properties"]["task_type"]
        self.assertEqual(field["anyOf"][0]["enum"], ["workflow", "agent"])
        self.assertIsNone(field.get("default"))
        self.assertIsNone(RunCreate().task_type)
        # 无效请求应在访问数据库或来源配置之前被拒绝。
        with patch("src.service.extraction_service.CrawlSettings.load", side_effect=AssertionError("source config read")):
            async with client_for(object()) as client:
                response = await client.post("/api/runs", json={"task_type": "agent"})
                self.assertEqual(response.status_code, 422, response.text)
                self.assertEqual((await client.post("/api/runs", json={"task_type": "invalid"})).status_code, 422)
                self.assertEqual((await client.post("/api/runs", json={"task_type": "auto"})).status_code, 422)
                with patch.object(TaskSettings, "load", return_value=TaskSettings(_env_file=None)):
                    self.assertEqual((await client.post("/api/runs", json={})).status_code, 422)
                self.assertEqual((await client.post("/api/runs", json={"mode": "auto"})).status_code, 422)
                self.assertEqual((await client.post("/api/runs", json={"task_type": "workflow", "question": "Nova"})).status_code, 422)


class ModePostgresTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.schema = "test_modes_" + uuid4().hex
        url = DatabaseSettings().sqlalchemy_url()
        self.admin = create_async_engine(url)
        async with self.admin.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{self.schema}"'))
        self.engine = create_async_engine(url, connect_args={"options": f"-csearch_path={self.schema}"})
        self.sessions = async_sessionmaker(self.engine)
        async with self.engine.begin() as connection:
            await connection.run_sync(metadata.create_all)
        self.crawl = CrawlSettings(
            newsnow=NewsNowSettings(enabled=False), platforms=PlatformSettings(enabled=False), interval=0,
            RAJ=RAJSettings(feeds=[RAJSource(id="wire", name="Wire", url="https://wire.example/feed")]))
        self.filters = FilterSettings(keyword=KeywordSettings(include=["Nova -> 科技"]))
        self.source_patch = patch("src.service.extraction_service.CrawlSettings.load", return_value=self.crawl)
        self.filter_patch = patch("src.service.extraction_service.load_filter_settings", return_value=self.filters)
        self.mode_patch = patch.object(TaskSettings, "load", return_value=TaskSettings(_env_file=None, default_task_type="workflow"))
        self.defaults = self.mode_patch.start()
        self.addCleanup(self.mode_patch.stop)
        self.source_patch.start()
        self.filter_patch.start()
        self.addCleanup(self.source_patch.stop)
        self.addCleanup(self.filter_patch.stop)

    async def asyncTearDown(self):
        await self.engine.dispose()
        async with self.admin.begin() as connection:
            await connection.execute(text(f'DROP SCHEMA "{self.schema}" CASCADE'))
        await self.admin.dispose()

    async def test_selected_modes_execute_and_remain_queryable(self):
        transport = httpx.MockTransport(lambda request: httpx.Response(200, json={
            "version": "https://jsonfeed.org/version/1", "items": [
                {"id": "1", "title": "Nova update", "url": "https://wire.example/1"}]}))
        async with client_for(self.sessions) as client:
            for mode in (None, "workflow"):
                with self.subTest(mode=mode):
                    response = await client.post("/api/runs", json={} if mode is None else {"task_type": mode})
                    self.assertEqual(response.status_code, 202, response.text)
                    run = response.json()
                    self.assertEqual((run["task_type"], run["resolved_mode"]), ("workflow", "workflow"))
                    run_id = UUID(run["run_id"])
                    await execute_run(run_id, session_factory=self.sessions, transport=transport)
                    row = (await client.get(run["status_url"])).json()
                    self.assertEqual(row["status"], "success", row)
                    self.assertEqual((row["task_type"], row["resolved_mode"]), ("workflow", "workflow"))
                    self.assertEqual((await client.get(run["result_url"])).status_code, 200)
                    news = (await client.get("/api/news")).json()
                    self.assertEqual(news["items"][0]["tags"], ["科技"])
            page = (await client.get("/api/runs")).json()
            self.assertEqual({r["task_type"] for r in page["items"]}, {"workflow"})

    async def test_default_agent_and_explicit_workflow_override_are_per_task(self):
        with patch.object(TaskSettings, "load", return_value=TaskSettings(_env_file=None, default_task_type="agent")) as defaults, \
             patch("config.agent_settings.load_agent_snapshot", return_value={"fixture": "analysis"}):
            async with client_for(self.sessions) as client:
                for body in ({"question": "Nova"}, {"task_type": "workflow"}, {"question": "Nova"}):
                    defaults.reset_mock()
                    response = await client.post("/api/runs", json=body)
                    self.assertEqual(response.status_code, 202, response.text)
                    mode = "workflow" if "task_type" in body else "agent"
                    self.assertEqual(response.json()["task_type"], mode)
                    self.assertEqual(response.json()["resolved_mode"], mode)
                    self.assertEqual(defaults.call_count, 0 if "task_type" in body else 1)

    async def test_idempotency_resume_and_cancel_preserve_selection(self):
        run_id = uuid4()
        async with client_for(self.sessions) as client:
            original = await client.post("/api/runs", json={"run_id": str(run_id)})
            self.assertEqual(original.status_code, 202, original.text)
            snapshot = (await require_run(self.sessions, run_id))["config_snapshot"]
            self.defaults.return_value = TaskSettings(_env_file=None, default_task_type="agent")
            # 同一任务 ID 已被接受后，新请求及默认值不能修改原任务执行方式。
            repeated = await client.post("/api/runs", json={"run_id": str(run_id), "task_type": "agent", "question": "Nova"})
            self.assertEqual(repeated.status_code, 202, repeated.text)
            self.assertEqual(repeated.json()["task_type"], "workflow")
            version, _ = await begin_run(self.sessions, run_id, {})
            await mark_terminated(self.sessions, run_id, version, "failed")
            resumed = await client.post(f"/api/runs/{run_id}/resume")
            self.assertEqual(resumed.status_code, 202, resumed.text)
            self.assertEqual(resumed.json()["task_type"], "workflow")
            cancelled = await client.post(f"/api/runs/{run_id}/cancel")
            self.assertEqual(cancelled.json()["task_type"], "workflow")
            row = await require_run(self.sessions, run_id)
            self.assertEqual(row["config_snapshot"], snapshot)
            async with self.sessions() as session:
                self.assertEqual((await session.execute(select(func.count()).select_from(task_outbox))).scalar_one(), 1)

    async def test_queued_agent_selection_never_falls_back_to_workflow(self):
        snapshot = prepare_run(RunCreate(task_type="workflow"))
        snapshot["execution"].update(task_type="agent", resolved_mode="agent")
        run_id = await submit_run(self.sessions, snapshot)
        with patch("src.service.extraction_service.select_news", side_effect=AssertionError("workflow executed")) as lookup:
            await execute_run(run_id, session_factory=self.sessions)
            lookup.assert_not_called()
        row = await require_run(self.sessions, run_id)
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["task_type"], "agent")
        self.assertIsNone(row["collected_at"])


if __name__ == "__main__":
    unittest.main()
