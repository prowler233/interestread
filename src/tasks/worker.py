"""后台入口。投递进程把任务发给 Celery，worker 按任务类型执行 Workflow 或调查。"""
import asyncio
import json
import logging
from uuid import UUID
from time import monotonic, perf_counter

from celery import Celery
from src.db.mysql import async_sessionmaker, create_async_engine
from redis.asyncio import Redis

from src.tasks.settings import QueueSettings
from src.db.settings import DatabaseSettings
from src.db.database import ExecutionLost, now
from src.workflow.pipeline import run_pipeline
from src.tasks.runs import (RunInProgress, fail_unclaimed, get_run_execution,
    finish_pending_pause, next_dispatch, record_dispatch, reconcile_runs, lock_dispatcher,
    schedule_worker_retry)
from src.tasks.dispatch import DispatchAdmission
from src.telemetry.tracing import current_span_id, log_event, log_exception_once, span, trace, trace_headers
from src.telemetry.logging import configure_logging


logger = logging.getLogger(__name__)
configure_logging("worker")
queue_settings = QueueSettings()
celery_app = Celery("interetread", broker=queue_settings.redis_url.get_secret_value())
celery_app.conf.update(
    task_ignore_result=True, task_acks_late=True, task_reject_on_worker_lost=True,
    worker_concurrency=queue_settings.worker_concurrency,
    worker_prefetch_multiplier=1, worker_cancel_long_running_tasks_on_connection_loss=True,
    task_serializer="json", accept_content=["json"], task_default_queue=queue_settings.queue_name,
    broker_connection_timeout=2, broker_transport_options={"socket_timeout": 2, "socket_connect_timeout": 2,
                              "global_keyprefix": queue_settings.queue_name + ":"},
    task_publish_retry=False, broker_connection_retry_on_startup=True,
)

async def execute_run(run_id, *, session_factory=None, ai_client=None, hooks=None, headers=None):
    with span("worker.execute", run_id=run_id, headers=headers, kind=trace.SpanKind.CONSUMER) as current:
        log_event(logger, logging.DEBUG, "worker_received", run_id=run_id)
        return await _execute_run(run_id, session_factory, ai_client, hooks, current)


async def _execute_run(run_id, session_factory, ai_client, hooks, current):
    started = perf_counter()
    engine = None
    if session_factory is None:
        engine = create_async_engine(DatabaseSettings().sqlalchemy_url(), hide_parameters=True)
        session_factory = async_sessionmaker(engine)
    try:
        row = await get_run_execution(session_factory, run_id)
        if row is None or row["status"] not in ("queued", "running"):
            log_event(logger, logging.DEBUG, "worker_skipped", run_id=run_id)
            return
        if not row["execution_version"]:
            log_event(logger, logging.INFO, "worker_started", run_id=run_id)
        try:
            if row["config_snapshot"].get("execution", {}).get("resolved_mode") == "agent":
                from src.analysis.service import execute_analysis
                await execute_analysis(session_factory, run_id, row["config_snapshot"], client=ai_client, hooks=hooks)
            else:
                result = await run_pipeline(run_id=run_id, session_factory=session_factory,
                    prepared_snapshot=row["config_snapshot"], staged=True)
                if result is not None and result.status == "failed":
                    current.set_attribute("error.type", "WorkflowFailed")
                    current.set_status(trace.StatusCode.ERROR)
        except ExecutionLost as exc:
            try:
                await finish_pending_pause(session_factory, run_id)
            except Exception as pause_error:
                log_event(logger, logging.ERROR, "workflow_pause_finalize_failed", run_id=run_id,
                          error_type=type(pause_error).__name__)
            log_event(logger, logging.DEBUG, "worker_skipped", run_id=run_id,
                      error_type=type(exc).__name__)
            return
        except RunInProgress as exc:
            log_event(logger, logging.DEBUG, "worker_skipped", run_id=run_id, error_type=type(exc).__name__)
            # 重复投递或任务已取消，由数据库状态决定结果。
            return
        except Exception as exc:
            current.set_status(trace.StatusCode.ERROR)
            current.set_attribute("error.type", type(exc).__name__)
            await fail_unclaimed(session_factory, run_id, type(exc).__name__,
                                 expected_version=row["execution_version"])
            elapsed = round((perf_counter() - started) * 1000, 3)
            if not log_exception_once(
                logger, "worker_run_failed", exc, run_id=run_id, stage="worker",
                request_target=f"run:{run_id}", duration_ms=elapsed, retry_count=0,
                context={"component": "worker", "task": "execute_run"},
            ):
                log_event(logger, logging.ERROR, "worker_run_failed", run_id=run_id,
                          error_type=type(exc).__name__, duration_ms=elapsed)
            return exc
    finally:
        if engine is not None:
            await engine.dispose()

@celery_app.task(name="interetread.execute_run", bind=True, max_retries=3)
def process_run(self, run_id):
    failure = asyncio.run(execute_run(UUID(run_id), headers=self.request.headers))
    if failure is None:
        return
    from src.workflow.pipeline import InvalidRunSettings
    if isinstance(failure, (InvalidRunSettings, ValueError, TypeError, PermissionError, ExecutionLost)):
        return
    engine = create_async_engine(DatabaseSettings().sqlalchemy_url(), hide_parameters=True)
    try:
        sessions = async_sessionmaker(engine)
        row = asyncio.run(get_run_execution(sessions, UUID(run_id)))
        if row is None or row["status"] != "failed":
            return
        delay = asyncio.run(schedule_worker_retry(
            sessions, UUID(run_id), expected_version=row["execution_version"],
            max_retries=self.max_retries))
    finally:
        asyncio.run(engine.dispose())
    if delay is not None:
        log_event(logger, logging.WARNING, "worker_retry_scheduled", run_id=run_id,
                  attempt=self.request.retries + 1, delay_seconds=delay,
                  error_type=type(failure).__name__)
        raise self.retry(countdown=delay, exc=RuntimeError(type(failure).__name__))


async def dispatch_one(sessions, publish, redispatch_seconds=None, *, settings=None, admission=None):
    """锁住发件箱记录，直到本次投递尝试的结果保存完成。"""
    settings = settings or QueueSettings()
    async with sessions.begin() as session:
        if not await lock_dispatcher(session):
            return False
        timestamp = now()
        run_id = await next_dispatch(session, timestamp, settings)
        if run_id is None:
            return False
        if admission is not None:
            decision = await admission.acquire()
            if not decision.allowed:
                log_event(logger, logging.DEBUG, "task_dispatch_paused", run_id=run_id, **decision.model_dump())
                return False
        failure = None
        try:
            with span("outbox.publish", run_id=run_id, kind=trace.SpanKind.PRODUCER):
                publish_span = current_span_id(run_id)
                await publish(run_id)
        except Exception as exc:
            # 异常消息可能包含凭据，因此只保存异常类型。
            failure = type(exc).__name__
            log_exception_once(
                logger, "outbox_publish_failed", exc, run_id=run_id,
                level=logging.WARNING, stage="dispatch", request_target="outbox.publish",
                retry_count=0, context={"component": "dispatcher"},
            )
        await record_dispatch(session, run_id, timestamp=now(),
            redispatch_seconds=redispatch_seconds if redispatch_seconds is not None else settings.redispatch_seconds,
            redispatch_max_seconds=settings.redispatch_max_seconds, failure=failure)
        log_event(logger, logging.WARNING if failure else logging.DEBUG,
                  "task_dispatch_failed" if failure else "task_dispatched",
                  run_id=run_id, span_id=publish_span, error_type=failure)
        return True


async def retention_loop(sessions):
    """定期小批处理，独立于任务投递循环，多个进程通过行锁避开重复清理。"""
    from src.news.library import cleanup_expired_news
    while True:
        try:
            count = await cleanup_expired_news(sessions)
            if count:
                logger.info("本批清理过期资讯内容 %d 条", count)
        except Exception as exc:
            logger.warning("资讯清理失败 %s", type(exc).__name__)
        await asyncio.sleep(3600)


async def listen_for_workflow(redis, wake):
    """Redis wakeups accelerate the existing durable outbox polling path."""
    while True:
        try:
            async with redis.pubsub() as subscription:
                await subscription.subscribe("interestread_workflow")
                async for message in subscription.listen():
                    if message["type"] == "message":
                        wake.set()
        except Exception as exc:
            log_event(logger, logging.WARNING, "workflow_listener_failed", error_type=type(exc).__name__)
            await asyncio.sleep(5)


async def serve():
    settings = QueueSettings()
    engine = create_async_engine(DatabaseSettings().sqlalchemy_url(), hide_parameters=True)
    sessions = async_sessionmaker(engine)
    redis = Redis.from_url(settings.redis_url.get_secret_value(), socket_timeout=2, socket_connect_timeout=2)
    admission = DispatchAdmission(redis, settings)
    from src.notifications.service import notification_loop
    retention = asyncio.create_task(retention_loop(sessions))
    notifications = asyncio.create_task(notification_loop(sessions))
    wake = asyncio.Event()
    listener = asyncio.create_task(listen_for_workflow(redis, wake))
    next_reconcile = 0
    async def publish(run_id):
        await asyncio.to_thread(celery_app.send_task, "interetread.execute_run",
                                args=[str(run_id)], task_id=str(run_id), headers=trace_headers())
    try:
        while True:
            try:
                if monotonic() >= next_reconcile:
                    result = await reconcile_runs(sessions, settings)
                    logger.debug(json.dumps({"event": "task_reconciled", **result.model_dump()}))
                    next_reconcile = monotonic() + settings.reconcile_interval
                wake.clear()
                admission.last_decision = None
                if await dispatch_one(sessions, publish, settings=settings, admission=admission):
                    continue
                wait = settings.poll_interval
                if admission.last_decision and admission.last_decision.reason == "rate_limited":
                    wait = min(wait, 1 / settings.dispatch_rate_per_second)
                if admission.last_decision and not admission.last_decision.allowed:
                    await asyncio.sleep(wait)
                else:
                    try:
                        await asyncio.wait_for(wake.wait(), timeout=wait)
                    except TimeoutError:
                        pass
                continue
            except Exception as exc:
                if not log_exception_once(
                    logger, "task_dispatch_failed", exc, stage="dispatch",
                    request_target="outbox.reconcile", retry_count=0,
                    context={"component": "dispatcher"},
                ):
                    log_event(logger, logging.ERROR, "task_dispatch_failed",
                              error_type=type(exc).__name__)
            await asyncio.sleep(settings.poll_interval)
    finally:
        retention.cancel()
        listener.cancel()
        notifications.cancel()
        await asyncio.gather(retention, listener, notifications, return_exceptions=True)
        await redis.aclose()
        await engine.dispose()

if __name__ == "__main__":
    configure_logging("worker", stream=True)
    try:
        asyncio.run(serve())
    except KeyboardInterrupt:
        pass
