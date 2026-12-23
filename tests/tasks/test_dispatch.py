"""在隔离 MySQL 模式和随机 Redis 队列中验证可靠投递策略。"""
import asyncio
import unittest
from datetime import timedelta
from unittest.mock import patch
from uuid import uuid4
from pathlib import Path

from alembic import command
from alembic.config import Config
from pydantic import ValidationError
from redis.asyncio import Redis
from sqlalchemy import create_engine, delete, select, text, update
from src.db.mysql import async_sessionmaker, create_async_engine

from src.tasks.settings import QueueSettings
from src.db.settings import DatabaseSettings
from src.db.database import ExecutionLost, guard, now
from src.analysis.store import AnalysisStore
from src.db.tables import metadata, processing_runs, processing_errors, task_outbox
from src.tasks.dispatch import DispatchAdmission, DispatchDecision
from src.tasks.runs import (begin_run, cancel_run, finish_pending_pause, heartbeat, mark_terminated,
    pause_run, reconcile_runs, resume_run, schedule_worker_retry, submit_run)
from src.tasks.worker import dispatch_one, execute_run


class DispatchSettingsTests(unittest.TestCase):
    def test_invalid_thresholds(self):
        for values in ({"redispatch_seconds": 60, "redispatch_max_seconds": 30},
                       {"max_dispatch_attempts": 0}, {"dispatch_rate_per_second": 0}):
            with self.assertRaises(ValidationError):
                QueueSettings(**values)


class DispatchDatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def test_deferred_error_keeps_original_time_and_only_five_fields(self):
        from opentelemetry.sdk.trace import TracerProvider
        from src.telemetry.tracing import RunIds, span, current_span_id
        from src.tasks.failures import ProcessingError, RunFailureRecorder
        provider = TracerProvider(id_generator=RunIds())
        self.addCleanup(provider.shutdown)
        run_id = await submit_run(self.sessions, {})
        version, _ = await begin_run(self.sessions, run_id, {})
        recorder = RunFailureRecorder(self.sessions, run_id, version)
        error = ProcessingError(stage="fetch", error_type="TimeoutError", reason="仅供数据库核查", attempts=3)
        with patch("src.telemetry.tracing._provider", return_value=provider), self.assertLogs("src.tasks.failures") as logs:
            with span("workflow.collect_filter", run_id=run_id):
                sid = current_span_id(run_id)
                with patch("src.tasks.failures.save_run_failure", side_effect=ConnectionError):
                    await recorder.report(error)
            before_retry = now()
            with span("workflow.store", run_id=run_id):
                errors, failed = await recorder.summarize()
        self.assertFalse(failed)
        self.assertEqual(len(errors), 1)
        from src.contracts.errors import ErrorCode
        self.assertEqual(errors[0].stage, "fetch")
        self.assertEqual(errors[0].error_code, ErrorCode.TIMEOUT)
        self.assertNotIn(error.reason, str(logs.output))
        self.assertIn(sid, str(logs.output))
        async with self.sessions() as session:
            row = (await session.execute(select(processing_errors).where(
                processing_errors.c.run_id == run_id))).mappings().one()
        self.assertEqual(set(row), {"id", "run_id", "stage", "source_id", "attempts",
                                    "error_count", "trace_id", "error_code", "occurred_at"})
        self.assertEqual(row["stage"], "fetch")
        self.assertEqual(row["error_code"], ErrorCode.TIMEOUT)
        self.assertLessEqual(row["occurred_at"], before_retry)

    async def asyncSetUp(self):
        self.schema = "test_dispatch_" + uuid4().hex
        self.admin = create_async_engine(DatabaseSettings().sqlalchemy_url())
        async with self.admin.begin() as connection:
            await connection.execute(text(f'CREATE DATABASE `{self.schema}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs'))
        self.engine = create_async_engine(DatabaseSettings().sqlalchemy_url().set(database=self.schema))
        self.sessions = async_sessionmaker(self.engine)
        async with self.engine.begin() as connection:
            await connection.run_sync(metadata.create_all)
        self.settings = QueueSettings(redispatch_seconds=5, redispatch_max_seconds=12,
            max_dispatch_attempts=3, pending_timeout_seconds=60)
        self.sent = []

    async def asyncTearDown(self):
        await self.engine.dispose()
        async with self.admin.begin() as connection:
            await connection.execute(text(f'DROP DATABASE `{self.schema}`'))
        await self.admin.dispose()

    async def publish(self, run_id):
        self.sent.append(run_id)

    async def outbox(self, run_id):
        async with self.sessions() as session:
            return (await session.execute(select(task_outbox).where(
                task_outbox.c.run_id == run_id))).mappings().one()

    async def run_row(self, run_id):
        async with self.sessions() as session:
            return (await session.execute(select(processing_runs).where(
                processing_runs.c.id == run_id))).mappings().one()

    async def test_analysis_can_resume_after_long_pause_without_using_retry_budget(self):
        snapshot = {
            "execution": {"resolved_mode": "agent"},
            "analysis": {"question": "核实事件", "limits": {
                "deadline_seconds": 180, "trace_retention_days": 1, "max_resumes": 0}},
        }
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        self.assertEqual((await pause_run(self.sessions, run_id))["status"], "paused")
        self.assertEqual((await store.state())["status"], "paused")
        with self.assertRaises(ExecutionLost):
            await heartbeat(self.sessions, run_id, version)
        old_pause = now() - timedelta(hours=2)
        from src.db.tables import analysis_sessions
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == run_id)
                                  .values(lease_expires_at=old_pause))
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id)
                                  .values(deadline_at=old_pause + timedelta(seconds=90)))

        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
        new_version, _ = await begin_run(self.sessions, run_id, snapshot)
        recovered = AnalysisStore(self.sessions, run_id, new_version, snapshot["analysis"])
        await recovered.open()
        state = await recovered.state()
        self.assertEqual(state["resume_count"], 0)
        self.assertGreater(state["deadline_at"], now() + timedelta(seconds=85))
        self.assertEqual(state["status"], "running")

    async def test_workflow_pause_drains_before_version_fence_and_survives_repeated_resume(self):
        from unittest.mock import AsyncMock
        snapshot = {"execution": {"resolved_mode": "workflow"}}
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        async with self.sessions.begin() as session:
            row = (await session.execute(select(processing_runs).where(
                processing_runs.c.id == run_id))).mappings().one()
            await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                summary={**row["summary"], "progress": {"phase": "processing", "version": version}}))
        with patch("src.workflow.redis_streams.fence_workflow_run", new=AsyncMock()) as fence:
            first = await pause_run(self.sessions, run_id)
            self.assertEqual(first["status"], "running")
            self.assertEqual(first["summary"]["progress"]["phase"], "pausing")
            self.assertEqual(first["execution_version"], version)
            again = await pause_run(self.sessions, run_id)
            self.assertEqual(again["execution_version"], version)
            self.assertFalse(await heartbeat(self.sessions, run_id, version))
            with self.assertRaises(ExecutionLost):
                async with self.sessions.begin() as session:
                    await guard(session, run_id, version)
            self.assertTrue(await finish_pending_pause(self.sessions, run_id))
            paused = await self.run_row(run_id)
            self.assertEqual((paused["status"], paused["execution_version"],
                              paused["summary"]["progress"]["phase"]),
                             ("paused", version + 1, "paused"))
            fence.assert_awaited()

            with patch("src.db.mysql.notify_workflow", new=AsyncMock()):
                self.assertEqual(await resume_run(self.sessions, run_id), "queued")
                resumed, _ = await begin_run(self.sessions, run_id, snapshot)
                async with self.sessions.begin() as session:
                    row = (await session.execute(select(processing_runs).where(
                        processing_runs.c.id == run_id))).mappings().one()
                    await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                        summary={**row["summary"], "progress": {"phase": "processing", "version": resumed}}))
                second_pause = await pause_run(self.sessions, run_id)
                self.assertEqual(second_pause["summary"]["progress"]["phase"], "pausing")
                self.assertTrue(await finish_pending_pause(self.sessions, run_id))
                final = await self.run_row(run_id)
                self.assertEqual((final["status"], final["execution_version"]), ("paused", resumed + 1))

    async def test_server_death_during_pausing_reconciles_to_fenced_paused(self):
        from types import SimpleNamespace
        from unittest.mock import AsyncMock
        snapshot = {"execution": {"resolved_mode": "workflow"}}
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        async with self.sessions.begin() as session:
            row = (await session.execute(select(processing_runs).where(
                processing_runs.c.id == run_id))).mappings().one()
            await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                summary={**row["summary"], "progress": {"phase": "processing", "version": version}}))
        with patch("src.workflow.redis_streams.fence_workflow_run", new=AsyncMock()):
            await pause_run(self.sessions, run_id)
            async with self.sessions.begin() as session:
                await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                    lease_expires_at=now() - timedelta(seconds=1)))
            result = await reconcile_runs(self.sessions, SimpleNamespace(
                pending_timeout_seconds=60, max_dispatch_attempts=5,
                reconcile_batch_size=100))
        paused = await self.run_row(run_id)
        self.assertEqual(result.recovered, 1)
        self.assertEqual((paused["status"], paused["execution_version"],
                          paused["summary"]["progress"]["phase"]),
                         ("paused", version + 1, "paused"))

    async def test_worker_retry_budget_is_finite_and_preserves_workflow_checkpoint(self):
        from unittest.mock import AsyncMock
        snapshot = {"execution": {"resolved_mode": "workflow"}}
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        checkpoint = {"generation": version, "jobs": {"feed": str(uuid4())}}
        async with self.sessions.begin() as session:
            await session.execute(update(task_outbox).where(task_outbox.c.run_id == run_id).values(
                workflow=checkpoint))
        with patch("src.workflow.redis_streams.fence_workflow_run", new=AsyncMock()), \
             patch("src.db.mysql.notify_workflow", new=AsyncMock()):
            await mark_terminated(self.sessions, run_id, version, "failed")
            first = await schedule_worker_retry(self.sessions, run_id,
                expected_version=version, max_retries=2)
            queued = await self.run_row(run_id)
            self.assertEqual((first, queued["status"], queued["summary"]["worker_retry_count"]),
                             (5, "queued", 1))
            self.assertEqual((await self.outbox(run_id))["workflow"], checkpoint)
            retry_version, _ = await begin_run(self.sessions, run_id, snapshot)
            await mark_terminated(self.sessions, run_id, retry_version, "failed")
            second = await schedule_worker_retry(self.sessions, run_id,
                expected_version=retry_version, max_retries=2)
            final_version = (await self.run_row(run_id))["execution_version"]
            self.assertEqual(second, 10)
            await begin_run(self.sessions, run_id, snapshot)
            row = await self.run_row(run_id)
            self.assertEqual(row["execution_version"], final_version + 1)
            # The budget is exhausted; another failed execution receives no automatic retry.
            await mark_terminated(self.sessions, run_id, row["execution_version"], "failed")
            self.assertIsNone(await schedule_worker_retry(self.sessions, run_id,
                expected_version=row["execution_version"], max_retries=2))

    async def test_analysis_renews_during_setup_and_failure_write(self):
        from src.analysis.service import execute_analysis
        from src.tasks.runs import mark_terminated
        snapshot = {"analysis": {"limits": {}}}
        run_id = await submit_run(self.sessions, snapshot)
        renewed = asyncio.Event()

        async def renew(*args):
            await heartbeat(*args)
            renewed.set()

        async def slow_setup(sessions):
            await asyncio.wait_for(renewed.wait(), 3)
            raise ValueError("模拟初始化失败")

        async def slow_finish(*args):
            renewed.clear()
            await asyncio.wait_for(renewed.wait(), 3)
            await mark_terminated(*args)

        with (patch("src.tasks.runs.HEARTBEAT_SECONDS", 0.05),
              patch("src.tasks.runs.heartbeat", renew),
              patch("src.analysis.service.purge_expired_traces", slow_setup),
              patch("src.analysis.service.mark_terminated", slow_finish)):
            with self.assertRaisesRegex(ValueError, "模拟初始化失败"):
                await execute_analysis(self.sessions, run_id, snapshot)
        self.assertEqual((await self.run_row(run_id))["status"], "failed")

    async def test_workflow_heartbeat_failure_during_owner_lookup_is_recoverable(self):
        from src.workflow.pipeline import run_pipeline
        run_id = await submit_run(self.sessions, {})

        async def delayed_lookup(*args):
            await asyncio.wait_for(asyncio.Event().wait(), 3)

        with (patch("src.tasks.runs.HEARTBEAT_SECONDS", 0.05),
              patch("src.tasks.runs.heartbeat", side_effect=ConnectionError),
              patch("src.workflow.pipeline.CrawlSettings.load", return_value=object()),
              patch("src.workflow.pipeline.restore_settings", return_value=(None, None)),
              patch("src.workflow.pipeline.get_run_execution", delayed_lookup)):
            with self.assertRaises(ExecutionLost):
                await run_pipeline(session_factory=self.sessions, run_id=run_id, prepared_snapshot={})
        self.assertEqual((await self.run_row(run_id))["status"], "running")

    async def test_stale_worker_error_cannot_fail_requeued_run(self):
        run_id = await submit_run(self.sessions, {})

        async def delayed_error(**kwargs):
            await begin_run(self.sessions, run_id, {})
            async with self.sessions.begin() as session:
                await session.execute(update(processing_runs).where(processing_runs.c.id == run_id)
                                      .values(lease_expires_at=now() - timedelta(seconds=1)))
            await reconcile_runs(self.sessions, self.settings)
            raise ValueError("旧执行者延迟报错")

        with patch("src.tasks.worker.run_pipeline", delayed_error):
            await execute_run(run_id, session_factory=self.sessions)
        self.assertEqual((await self.run_row(run_id))["status"], "queued")
        with patch("src.tasks.worker.run_pipeline", side_effect=ValueError):
            await execute_run(run_id, session_factory=self.sessions)
        self.assertEqual((await self.run_row(run_id))["status"], "failed")

    async def test_backoff_limit_and_explicit_resume(self):
        run_id = await submit_run(self.sessions, {})
        stamp = now()
        async def broken(run_id):
            raise ConnectionError("不能保存含凭据的异常详情")
        for attempt, delay in enumerate((5, 10, 12), start=1):
            with patch("src.tasks.worker.now", return_value=stamp):
                self.assertTrue(await dispatch_one(self.sessions,
                    broken if attempt == 2 else self.publish, settings=self.settings))
            row = await self.outbox(run_id)
            self.assertEqual(row["dispatch_count"], attempt)
            self.assertEqual(row["dispatch_attempts"], attempt)
            self.assertEqual(row["available_at"], stamp + timedelta(seconds=delay))
            self.assertEqual(row["delivery_failed"], attempt == 2)
            self.assertFalse(await dispatch_one(self.sessions, self.publish, settings=self.settings))
            stamp = row["available_at"]
        # 最后一次发送仍有完整领取窗口，耗尽后巡检使旧消息无法执行。
        self.assertEqual((await reconcile_runs(self.sessions, self.settings)).failed, 0)
        with patch("src.tasks.runs.now", return_value=stamp):
            self.assertEqual((await reconcile_runs(self.sessions, self.settings)).failed, 1)
        self.assertEqual((await self.run_row(run_id))["status"], "failed")
        self.assertIsNone((await begin_run(self.sessions, run_id, {}))[0])
        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
        row = await self.outbox(run_id)
        self.assertEqual(row["dispatch_attempts"], 0)
        self.assertEqual(row["dispatch_count"], 3)
        self.assertTrue(await dispatch_one(self.sessions, self.publish, settings=self.settings))

    async def test_pending_timeout_even_when_broker_unavailable(self):
        run_id = await submit_run(self.sessions, {})
        async with self.sessions.begin() as session:
            await session.execute(update(task_outbox).values(
                pending_since=now() - timedelta(seconds=61), available_at=now() + timedelta(hours=1)))
        self.assertEqual((await reconcile_runs(self.sessions, self.settings)).failed, 1)
        self.assertEqual((await reconcile_runs(self.sessions, self.settings)).failed, 0)
        from src.tasks.failures import errors_for
        errors = await errors_for(self.sessions, run_id)
        self.assertEqual([row.stage for row in errors], ["dispatch_policy"])
        self.assertEqual([row.attempts for row in errors], [0])
        self.assertIsNone((await begin_run(self.sessions, run_id, {}))[0])
        self.assertEqual(self.sent, [])

    async def test_rate_limit_preserves_attempts_but_not_wait_deadline(self):
        run_id = await submit_run(self.sessions, {})
        class Paused:
            async def acquire(self):
                return DispatchDecision(allowed=False, reason="rate_limited", queue_depth=1000)
        self.assertFalse(await dispatch_one(self.sessions, self.publish,
            settings=self.settings, admission=Paused()))
        self.assertEqual((await self.outbox(run_id))["dispatch_attempts"], 0)
        with patch("src.tasks.runs.now", return_value=now() + timedelta(seconds=61)):
            self.assertEqual((await reconcile_runs(self.sessions, self.settings)).failed, 1)
        self.assertEqual(self.sent, [])

    async def test_repair_missing_outbox_recover_lease_and_fence(self):
        missing = await submit_run(self.sessions, {})
        expired = await submit_run(self.sessions, {})
        active = await submit_run(self.sessions, {})
        cancelled = await submit_run(self.sessions, {})
        old_version, _ = await begin_run(self.sessions, expired, {})
        await begin_run(self.sessions, active, {})
        await cancel_run(self.sessions, cancelled)
        async with self.sessions.begin() as session:
            await session.execute(delete(task_outbox).where(task_outbox.c.run_id == missing))
            await session.execute(update(processing_runs).where(processing_runs.c.id == expired).values(
                lease_expires_at=now() - timedelta(seconds=1)))
        result = await reconcile_runs(self.sessions, self.settings)
        self.assertEqual(result.model_dump(), {"repaired": 1, "recovered": 1, "failed": 0})
        self.assertEqual((await self.run_row(active))["status"], "running")
        self.assertEqual((await self.run_row(cancelled))["status"], "cancelled")
        async with self.sessions.begin() as session:
            with self.assertRaises(ExecutionLost):
                await guard(session, expired, old_version)
        version, _ = await begin_run(self.sessions, expired, {})
        self.assertGreater(version, old_version)
        self.assertEqual((await reconcile_runs(self.sessions, self.settings)).recovered, 0)

    async def test_concurrent_dispatch_and_redis_failure(self):
        run_id = await submit_run(self.sessions, {})
        class Unavailable:
            async def acquire(self):
                raise ConnectionError("Redis 不可用")
        with self.assertRaises(ConnectionError):
            await dispatch_one(self.sessions, self.publish, settings=self.settings, admission=Unavailable())
        self.assertEqual((await self.outbox(run_id))["dispatch_count"], 0)
        self.assertEqual(self.sent, [])
        results = await asyncio.gather(*[dispatch_one(self.sessions, self.publish,
            settings=self.settings) for _ in range(4)])
        self.assertEqual(sum(results), 1)
        self.assertEqual(self.sent, [run_id])

    async def test_exhausted_analysis_has_terminal_reason_and_can_resume(self):
        run_id = await submit_run(self.sessions, {})
        version, _ = await begin_run(self.sessions, run_id, {})
        snapshot = {"question": "测试断点", "limits": {"deadline_seconds": 900, "trace_retention_days": 1}}
        store = AnalysisStore(self.sessions, run_id, version, snapshot)
        await store.open()
        original = await store.state()
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                lease_expires_at=now() - timedelta(seconds=1)))
            await session.execute(update(task_outbox).where(task_outbox.c.run_id == run_id).values(
                dispatch_attempts=3, dispatch_count=3))
        self.assertEqual((await reconcile_runs(self.sessions, self.settings)).failed, 1)
        state = await store.state()
        self.assertEqual((state["status"], state["termination_reason"]), ("failed", "dispatch_exhausted"))
        await resume_run(self.sessions, run_id)
        version, _ = await begin_run(self.sessions, run_id, {})
        resumed = AnalysisStore(self.sessions, run_id, version, snapshot)
        await resumed.open()
        state = await resumed.state()
        self.assertEqual(state["resume_count"], 1)
        self.assertEqual(state["deadline_at"], original["deadline_at"])

class DispatchRedisTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.settings = QueueSettings(queue_name="test_dispatch_" + uuid4().hex,
            dispatch_rate_per_second=10)
        self.redis = Redis.from_url(self.settings.redis_url.get_secret_value(),
            socket_timeout=2, socket_connect_timeout=2)
        self.admission = DispatchAdmission(self.redis, self.settings)

    async def asyncTearDown(self):
        await self.redis.delete(*self.admission.keys)
        await self.redis.aclose()

    async def test_shared_rate_limit(self):
        other = DispatchAdmission(self.redis, self.settings)
        results = await asyncio.gather(*[gate.acquire() for gate in [self.admission, other] * 4])
        self.assertEqual(sum(result.allowed for result in results), 1)
        self.assertEqual(sum(result.reason == "rate_limited" for result in results), 7)
        await asyncio.sleep(0.12)
        self.assertTrue((await other.acquire()).allowed)

    async def test_queue_depth_includes_priority_queues(self):
        queue, priority = self.admission.keys[1:3]
        await self.redis.rpush(queue, "1", "2")
        await self.redis.rpush(priority, "3", "4")
        decision = await self.admission.acquire()
        self.assertEqual((decision.allowed, decision.reason, decision.queue_depth), (True, "ready", 4))


if __name__ == "__main__":
    unittest.main()
