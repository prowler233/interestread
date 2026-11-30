"""任务生命周期、执行权、结果查询及可靠投递记录；资讯查询由 news_service 提供。"""
import asyncio
from contextlib import asynccontextmanager, suppress
from datetime import timedelta
from uuid import NAMESPACE_URL, uuid4, uuid5

from sqlalchemy import func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from src.db.database import fetch_page, guard, now
from src.db.tables import (
    analysis_model_calls, analysis_sessions, analysis_tool_calls,
    processing_errors, processing_runs, task_outbox,
)
from src.db.failures import ProcessingError, errors_for, insert_failure, list_failures
from src.news.collect import CollectionFailure, CollectionResult, CollectionSourceResult
from src.schemas import PipelineResult
from src.service.news_service import load_filter_outcomes, load_kept_news


class RunInProgress(RuntimeError):
    pass


LEASE_SECONDS = 120


async def begin_run(sessions, run_id, snapshot):
    async with sessions.begin() as session:
        timestamp = now()
        statement = pg_insert(processing_runs).values(id=run_id, status="running",
            execution_version=1, lease_expires_at=timestamp + timedelta(seconds=LEASE_SECONDS),
            started_at=timestamp, config_snapshot=snapshot, summary={}).on_conflict_do_nothing().returning(processing_runs.c.id)
        created = (await session.execute(statement)).scalar_one_or_none() is not None
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id).with_for_update())).mappings().one()
        if row["status"] in ("success", "partial", "cancelled") or (row["status"] == "failed" and row["collected_at"] is not None):
            return None, row["config_snapshot"]
        if created:
            return 1, row["config_snapshot"]
        if row["status"] == "running" and row["lease_expires_at"] > timestamp:
            raise RunInProgress("该批次仍在执行，请稍后查询或使用新批次 ID")
        version = row["execution_version"] + 1
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status="running", execution_version=version, finished_at=None,
            lease_expires_at=timestamp + timedelta(seconds=LEASE_SECONDS)))
        return version, row["config_snapshot"]


async def heartbeat(sessions, run_id, version):
    async with sessions.begin() as session:
        await guard(session, run_id, version)
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            lease_expires_at=now() + timedelta(seconds=LEASE_SECONDS)))


@asynccontextmanager
async def maintain_run_lease(sessions, run_id, version):
    owner = asyncio.current_task()

    async def check_active():
        await heartbeat(sessions, run_id, version)

    async def pulse():
        while True:
            await asyncio.sleep(30)
            try:
                await check_active()
            except Exception:
                # 执行者失去租约后，先取消当前执行，防止继续处理任务。
                owner.cancel()
                return

    task = asyncio.create_task(pulse())
    try:
        yield check_active
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


async def mark_terminated(sessions, run_id, version, status):
    async with sessions.begin() as session:
        await guard(session, run_id, version)
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status=status, finished_at=now()))

async def cancel_run(sessions, run_id):
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id).with_for_update())).mappings().one_or_none()
        if not row or row["status"] not in ("queued", "running"):
            return False
        error = ProcessingError(stage="run", error_type="Cancelled",
                                reason="用户取消本轮处理", key="external_cancel")
        await insert_failure(session, run_id, error, occurred_at=now(),
                             error_id=uuid5(NAMESPACE_URL, f"{run_id}:external_cancel"))
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status="cancelled", finished_at=now(), execution_version=row["execution_version"] + 1))
        await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id).values(
            status="cancelled", finished_at=now(), termination_reason="user_cancelled"))
        analysis_ids = select(analysis_sessions.c.id).where(analysis_sessions.c.run_id == run_id)
        await session.execute(update(analysis_model_calls).where(analysis_model_calls.c.session_id.in_(analysis_ids),
            analysis_model_calls.c.status == "running").values(status="interrupted", finished_at=now(),
                                                               error_type="UserCancelled"))
        await session.execute(update(analysis_tool_calls).where(analysis_tool_calls.c.session_id.in_(analysis_ids),
            analysis_tool_calls.c.status.in_(("pending", "running"))).values(status="failed", finished_at=now(),
                                                                           error_type="UserCancelled"))
        return True


async def load_run(sessions, run_id):
    async with sessions() as session:
        run = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id))).mappings().one_or_none()
        if not run or run["status"] in ("queued", "running"):
            return None
        collection = CollectionResult()
        if run["collected_at"] is not None:
            sources = [CollectionSourceResult.model_validate(source) for source in run["source_results"]]
            collection = CollectionResult(
                items=await load_kept_news(session, run_id),
                failures=[CollectionFailure.model_validate(failure) for failure in run["source_failures"]],
                empty_source_ids=[source.source_id for source in sources if source.status == "empty"],
                source_results=sources,
            )
        outcomes = await load_filter_outcomes(session, run_id)
    return PipelineResult(run_id=run_id, status=run["status"],
        collection=collection, outcomes=outcomes,
        errors=await errors_for(sessions, run_id), summary=run["summary"])


async def submit_run(sessions, snapshot, run_id=None):
    run_id = run_id or uuid4()
    async with sessions.begin() as session:
        timestamp = now()
        created = (await session.execute(pg_insert(processing_runs).values(
            id=run_id, status="queued", execution_version=0,
            started_at=timestamp, lease_expires_at=timestamp,
            config_snapshot=snapshot, summary={}
        ).on_conflict_do_nothing().returning(processing_runs.c.id))).scalar_one_or_none()
        if created is not None:
            await session.execute(pg_insert(task_outbox).values(
                run_id=run_id, available_at=timestamp, dispatch_count=0))
    return run_id

async def resume_run(sessions, run_id):
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id).with_for_update())).mappings().one_or_none()
        if row is None:
            return "missing"
        if row["status"] == "queued":
            return "queued"
        if row["collected_at"] is not None or row["status"] == "cancelled":
            return "terminal"
        timestamp = now()
        if row["status"] == "running" and row["lease_expires_at"] > timestamp:
            return "active"
        if row["status"] not in ("failed", "running"):
            return "terminal"
        if row["config_snapshot"].get("execution", {}).get("resolved_mode") == "agent":
            state = (await session.execute(select(analysis_sessions).where(
                analysis_sessions.c.run_id == run_id))).mappings().one_or_none()
            limit = row["config_snapshot"]["analysis"]["limits"].get("max_resumes", 3)
            if state and state["resume_count"] >= limit:
                return "exhausted"
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status="queued", finished_at=None, lease_expires_at=timestamp,
            execution_version=row["execution_version"] + 1))
        await session.execute(pg_insert(task_outbox).values(
            run_id=run_id, available_at=timestamp, dispatch_count=0
        ).on_conflict_do_update(index_elements=[task_outbox.c.run_id], set_={
            "available_at": timestamp, "last_error": None}))
        return "queued"

async def fail_unclaimed(sessions, run_id, error_type):
    """配置加载等领取前错误也必须可查询，不能无限留在排队中。"""
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id).with_for_update())).mappings().one_or_none()
        if not row or not (row["status"] == "queued" or
                row["status"] == "running" and row["lease_expires_at"] <= now()):
            return
        error = ProcessingError(stage="run", error_type=error_type,
            reason="后台执行未能开始，请检查服务配置后恢复任务", key="worker_start")
        await insert_failure(session, run_id, error, occurred_at=now(), error_id=uuid4())
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status="failed", finished_at=now(), execution_version=row["execution_version"] + 1))


def _run_query():
    count = select(func.count()).select_from(processing_errors).where(
        processing_errors.c.run_id == processing_runs.c.id).correlate(processing_runs).scalar_subquery()
    return select(
        processing_runs, count.label("error_count"),
        func.coalesce(processing_runs.c.config_snapshot["execution"]["task_type"].astext,
                      "workflow").label("task_type"),
        func.coalesce(processing_runs.c.config_snapshot["execution"]["resolved_mode"].astext,
                      "workflow").label("resolved_mode"),
        func.coalesce(task_outbox.c.dispatch_count, 0).label("dispatch_count"),
        task_outbox.c.last_error.label("dispatch_error")
    ).outerjoin(task_outbox)


async def get_run_record(sessions, run_id):
    async with sessions() as session:
        query = _run_query().where(processing_runs.c.id == run_id)
        row = (await session.execute(query)).mappings().one_or_none()
    return dict(row) if row is not None else None


async def get_run_status(sessions, run_id):
    async with sessions() as session:
        query = select(processing_runs.c.status).where(processing_runs.c.id == run_id)
        return (await session.execute(query)).scalar_one_or_none()


async def get_run_execution(sessions, run_id):
    async with sessions() as session:
        query = select(processing_runs.c.status, processing_runs.c.config_snapshot).where(
            processing_runs.c.id == run_id,
        )
        return (await session.execute(query)).mappings().one_or_none()


async def list_run_records(sessions, *, status, limit, offset):
    conditions = [] if status is None else [processing_runs.c.status == status]
    query = _run_query().where(*conditions).order_by(processing_runs.c.started_at.desc(), processing_runs.c.id)
    count = select(func.count()).select_from(processing_runs).where(*conditions)
    return await fetch_page(sessions, query, count, limit=limit, offset=offset)


async def next_dispatch(session, timestamp):
    """在本次投递尝试期间，锁住一条待处理的发件箱记录。"""
    query = select(task_outbox.c.run_id).join(processing_runs).where(
        task_outbox.c.available_at <= timestamp,
        or_(processing_runs.c.status == "queued",
            (processing_runs.c.status == "running") & (processing_runs.c.lease_expires_at <= timestamp)),
    ).order_by(task_outbox.c.available_at, task_outbox.c.run_id)
    query = query.with_for_update(of=task_outbox, skip_locked=True).limit(1)
    return (await session.execute(query)).scalar_one_or_none()


async def record_dispatch(session, run_id, *, timestamp, redispatch_seconds, failure):
    await session.execute(update(task_outbox).where(task_outbox.c.run_id == run_id).values(
        dispatch_count=task_outbox.c.dispatch_count + 1,
        last_dispatched_at=timestamp,
        available_at=timestamp + timedelta(seconds=redispatch_seconds),
        last_error=failure,
    ))


class RunNotFound(LookupError):
    """请求的任务不存在。"""


class RunResultUnavailable(RuntimeError):
    """任务尚未结束，或已经恢复执行。"""


class RunCannotCancel(RuntimeError):
    """任务已经结束。"""


async def require_run(sessions, run_id):
    row = await get_run_record(sessions, run_id)
    if row is None:
        raise RunNotFound(run_id)
    return row


async def get_completed_result(sessions, run_id):
    row = await require_run(sessions, run_id)
    if row["status"] in ("queued", "running"):
        raise RunResultUnavailable("任务尚未结束，请继续查询状态")
    if row["resolved_mode"] == "agent":
        from src.service.analysis_service import analysis_result
        return await analysis_result(sessions, run_id, run=row)
    result = await load_run(sessions, run_id)
    if result is None:
        raise RunResultUnavailable("任务已恢复执行，请继续查询状态")
    return result


async def get_run_failures(sessions, run_id, *, limit, offset):
    await require_run(sessions, run_id)
    return await list_failures(sessions, run_id, limit=limit, offset=offset)


async def request_cancellation(sessions, run_id):
    row = await require_run(sessions, run_id)
    if row["status"] != "cancelled" and not await cancel_run(sessions, run_id):
        raise RunCannotCancel(run_id)
    return await require_run(sessions, run_id)
