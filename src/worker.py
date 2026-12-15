"""后台入口。投递进程把任务发给 Celery，worker 收到任务后调用 extraction_service 执行。"""
import asyncio
import json
import logging
from uuid import UUID
from time import monotonic

from celery import Celery
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from redis.asyncio import Redis

from config.api_settings import QueueSettings
from config.connect_settings import DatabaseSettings
from src.db.database import ExecutionLost, now
from src.service.extraction_service import run_pipeline
from src.service.run_service import (RunInProgress, fail_unclaimed, get_run_execution,
    next_dispatch, record_dispatch, reconcile_runs, lock_dispatcher)
from src.service.dispatch_service import DispatchAdmission
from src.tracing import current_span_id, log_event, span, trace, trace_headers


logger = logging.getLogger(__name__)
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

async def execute_run(run_id, *, session_factory=None, transport=None, ai_client=None, hooks=None, headers=None):
    with span("worker.execute", run_id=run_id, headers=headers, kind=trace.SpanKind.CONSUMER) as current:
        log_event(logger, logging.INFO, "worker_received", run_id=run_id)
        await _execute_run(run_id, session_factory, transport, ai_client, hooks, current)


async def _execute_run(run_id, session_factory, transport, ai_client, hooks, current):
    engine = None
    if session_factory is None:
        engine = create_async_engine(DatabaseSettings().sqlalchemy_url(), hide_parameters=True)
        session_factory = async_sessionmaker(engine)
    try:
        row = await get_run_execution(session_factory, run_id)
        if row is None or row["status"] not in ("queued", "running"):
            log_event(logger, logging.INFO, "worker_skipped", run_id=run_id)
            return
        try:
            if row["config_snapshot"].get("execution", {}).get("resolved_mode") == "agent":
                from src.service.analysis_service import execute_analysis
                await execute_analysis(session_factory, run_id, row["config_snapshot"], client=ai_client, hooks=hooks)
            elif row["config_snapshot"].get("kind") == "event_refresh":
                from src.service.event_service import update_event
                await update_event(session_factory, run_id, row["config_snapshot"], ai_client)
            else:
                result = await run_pipeline(run_id=run_id, session_factory=session_factory,
                    transport=transport, prepared_snapshot=row["config_snapshot"])
                if result.status == "failed":
                    current.set_attribute("error.type", result.errors[0].error_type if result.errors else "WorkflowFailed")
                    current.set_status(trace.StatusCode.ERROR)
        except (RunInProgress, ExecutionLost) as exc:
            log_event(logger, logging.INFO, "worker_skipped", run_id=run_id, error_type=type(exc).__name__)
            # 重复投递或任务已取消，由数据库状态决定结果。
            return
        except Exception as exc:
            current.set_status(trace.StatusCode.ERROR)
            current.set_attribute("error.type", type(exc).__name__)
            await fail_unclaimed(session_factory, run_id, type(exc).__name__,
                                 expected_version=row["execution_version"])
            log_event(logger, logging.ERROR, "worker_run_failed", run_id=run_id, error_type=type(exc).__name__)
    finally:
        if engine is not None:
            await engine.dispose()

@celery_app.task(name="interetread.execute_run", bind=True)
def process_run(self, run_id):
    asyncio.run(execute_run(UUID(run_id), headers=self.request.headers))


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
                log_event(logger, logging.INFO, "task_dispatch_paused", run_id=run_id, **decision.model_dump())
                return False
        failure = None
        try:
            with span("outbox.publish", run_id=run_id, kind=trace.SpanKind.PRODUCER):
                publish_span = current_span_id(run_id)
                await publish(run_id)
        except Exception as exc:
            # 异常消息可能包含凭据，因此只保存异常类型。
            failure = type(exc).__name__
        await record_dispatch(session, run_id, timestamp=now(),
            redispatch_seconds=redispatch_seconds if redispatch_seconds is not None else settings.redispatch_seconds,
            redispatch_max_seconds=settings.redispatch_max_seconds, failure=failure)
        log_event(logger, logging.WARNING if failure else logging.INFO,
                  "task_dispatch_failed" if failure else "task_dispatched",
                  run_id=run_id, span_id=publish_span, error_type=failure)
        return True


async def retention_loop(sessions):
    """定期小批处理，独立于任务投递循环，多个进程通过行锁避开重复清理。"""
    from src.service.news_service import cleanup_expired_news
    while True:
        try:
            count = await cleanup_expired_news(sessions)
            if count:
                logger.info("本批清理过期资讯内容 %d 条", count)
        except Exception as exc:
            logger.warning("资讯清理失败 %s", type(exc).__name__)
        await asyncio.sleep(3600)


async def serve():
    settings = QueueSettings()
    engine = create_async_engine(DatabaseSettings().sqlalchemy_url(), hide_parameters=True)
    sessions = async_sessionmaker(engine)
    redis = Redis.from_url(settings.redis_url.get_secret_value(), socket_timeout=2, socket_connect_timeout=2)
    admission = DispatchAdmission(redis, settings)
    retention = asyncio.create_task(retention_loop(sessions))
    next_reconcile = 0
    async def publish(run_id):
        await asyncio.to_thread(celery_app.send_task, "interetread.execute_run",
                                args=[str(run_id)], task_id=str(run_id), headers=trace_headers())
    try:
        while True:
            try:
                if monotonic() >= next_reconcile:
                    result = await reconcile_runs(sessions, settings)
                    logger.info(json.dumps({"event": "task_reconciled", **result.model_dump()}))
                    next_reconcile = monotonic() + settings.reconcile_interval
                admission.last_decision = None
                if await dispatch_one(sessions, publish, settings=settings, admission=admission):
                    continue
                wait = settings.poll_interval
                if admission.last_decision and admission.last_decision.reason == "rate_limited":
                    wait = min(wait, 1 / settings.dispatch_rate_per_second)
                await asyncio.sleep(wait)
                continue
            except Exception as exc:
                logger.error(json.dumps({"event": "task_dispatch_failed", "error_type": type(exc).__name__}))
            await asyncio.sleep(settings.poll_interval)
    finally:
        retention.cancel()
        await asyncio.gather(retention, return_exceptions=True)
        await redis.aclose()
        await engine.dispose()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(serve())
    except KeyboardInterrupt:
        pass
