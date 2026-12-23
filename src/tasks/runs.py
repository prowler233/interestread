from src.db.mysql import notify_workflow
"""任务生命周期、执行权、结果查询及可靠投递记录；资讯查询由 news_service 提供。"""
import asyncio
import logging
from time import time_ns
from src.telemetry.tracing import trace_id, log_event, span, trace
from contextlib import asynccontextmanager, suppress
from datetime import timedelta
from uuid import NAMESPACE_URL, uuid4, uuid5

from sqlalchemy import delete, func, or_, select, update, text
from pydantic import BaseModel
from src.db.mysql import insert as pg_insert

from src.db.database import ExecutionLost, fetch_page, guard, now
from src.tasks.limits import check_admission
from src.db.tables import (
    analysis_messages, analysis_model_calls, analysis_sessions, analysis_tool_calls,
    collection_observations, device_jobs, news_items,
    processing_errors, processing_runs, report_archives, report_reviews, task_outbox,
)
from src.tasks.failures import (ErrorRead, ProcessingError, SOURCE_FAILURE_STAGES, errors_for,
                             failure_context, insert_failure, list_failures)
from src.notifications.service import queue_terminal_notification
from src.sources.collect import CollectionFailure, CollectionResult, CollectionSourceResult
from src.contracts.schemas import PipelineResult
from src.news.library import load_filter_outcomes, load_kept_news

logger = logging.getLogger(__name__)


class RunInProgress(RuntimeError):
    pass


LEASE_SECONDS = 120
HEARTBEAT_SECONDS = 30
UNFINISHED_STATUSES = ("queued", "running", "paused")


async def begin_run(sessions, run_id, snapshot):
    async with sessions.begin() as session:
        timestamp = now()
        await session.execute(pg_insert(processing_runs).values(id=run_id, status="queued",
            execution_version=0, lease_expires_at=timestamp,
            started_at=timestamp, config_snapshot=snapshot, summary={}).on_conflict_do_nothing())
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id).with_for_update())).mappings().one()
        # 失败任务只能先由 resume 恢复为 queued，防止旧消息越过巡检终态重新领取。
        if row["status"] not in ("queued", "running"):
            return None, row["config_snapshot"]
        # 等待并发事务释放行锁的时间不能占用新执行者的租期。
        timestamp = now()
        if row["status"] == "running" and row["lease_expires_at"] > timestamp:
            raise RunInProgress("该批次仍在执行，请稍后查询或使用新批次 ID")
        version = row["execution_version"] + 1
        summary = row["summary"]
        if not paused:
            summary = dict(summary, worker_retry_count=0)
        progress = summary.get("progress", {})
        if progress.get("phase") in ("waiting_device", "processing", "paused"):
            summary = dict(summary, progress=dict(progress, version=version, phase="processing"))
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status="running", execution_version=version, finished_at=None, summary=summary,
            lease_expires_at=timestamp + timedelta(seconds=LEASE_SECONDS)))
        return version, row["config_snapshot"]


async def save_workflow_progress(sessions, run_id, version, progress):
    """仅在本次执行权有效时更新临时统计，最终结果仍由结束事务写入。"""
    async with sessions.begin() as session:
        row = await guard(session, run_id, version)
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            summary={**row["summary"], "progress": dict(progress(), version=version)}))


async def workflow_progress(sessions, owner_id):
    """按用户读取活动任务，已入库数只取已提交观察，恢复重跑不重复计数。"""
    from src.db.tables import collection_observations
    r, o = processing_runs.c, collection_observations.c
    stored = select(func.count()).where(o.run_id == r.id, o.filter_status == "kept").scalar_subquery()
    error_count = select(func.count()).where(processing_errors.c.run_id == r.id).scalar_subquery()
    processing_error_count = select(func.count()).where(
        processing_errors.c.run_id == r.id,
        processing_errors.c.stage.not_in(SOURCE_FAILURE_STAGES),
    ).scalar_subquery()
    scope = (r.owner_id == owner_id, r.config_snapshot["execution"]["task_type"].astext == "workflow")
    async with sessions() as session:
        rows = (await session.execute(select(
            r.id, r.status, r.execution_version, r.started_at,
            r.summary["progress"], stored, error_count, processing_error_count,
            r.config_snapshot["max_items"].as_integer()
        ).where(*scope, r.status.in_(UNFINISHED_STATUSES)).order_by(r.id))).all()
        finished = await session.scalar(select(func.max(r.finished_at)).where(*scope))
        previews, stage_counts = {}, {}
        ids = [row[0] for row in rows]
        if ids:
            e = processing_errors.c
            # 任务 ID 来自上面的归属查询；限制每个任务的预览量，避免 SSE 携带完整历史。
            ranked = select(processing_errors, func.row_number().over(
                partition_by=e.run_id, order_by=(e.occurred_at.desc(), e.id.desc())).label("rank")
            ).where(e.run_id.in_(ids)).subquery()
            recent = (await session.execute(select(ranked).where(ranked.c.rank <= 8)
                .order_by(ranked.c.occurred_at.desc(), ranked.c.id.desc()))).mappings()
            for item in recent:
                previews.setdefault(str(item["run_id"]), []).append(ErrorRead.model_validate(item).model_dump(mode="json"))
            counts = (await session.execute(select(e.run_id, e.stage, func.count())
                .where(e.run_id.in_(ids)).group_by(e.run_id, e.stage))).all()
            for run_id, stage, count in counts:
                stage_counts.setdefault(str(run_id), {})[stage] = count
    active = {}
    for uid, status, version, started_at, counters, total, errors, proc_errors, target in rows:
        if not counters or counters.get("version") != version:
            counters = {}
        active[str(uid)] = dict(counters, stored=total, status=status,
                                error_preview=previews.get(str(uid), []),
                                error_stage_counts=stage_counts.get(str(uid), {}),
                                target=target,
                                error_count=errors,
                                processing_error_count=proc_errors,
                                failed_source_count=counters.get("failed_sources", 0),
                                filter_excluded_count=counters.get("filter_excluded_count", 0),
                                version=version,
                                failed=counters.get("failed", 0),
                                started_at=started_at.isoformat() if started_at else None)
    return {"active": active, "finished": finished.isoformat() if finished else None}


async def heartbeat(sessions, run_id, version):
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id).with_for_update())).mappings().one_or_none()
        if (row is None or row["status"] != "running" or row["execution_version"] != version
                or row["lease_expires_at"] <= now()):
            raise ExecutionLost("批次已取消或执行权已失效")
        if row["summary"].get("progress", {}).get("phase") == "pausing":
            return False
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            lease_expires_at=now() + timedelta(seconds=LEASE_SECONDS)))
        return True


@asynccontextmanager
async def maintain_run_lease(sessions, run_id, version):
    owner = asyncio.current_task()
    pause_requested = asyncio.Event()

    async def check_active(force=False):
        if force:
            active = await heartbeat(sessions, run_id, version)
            if not active:
                pause_requested.set()
        return not pause_requested.is_set()

    async def pulse():
        while True:
            await asyncio.sleep(5)
            try:
                if not await heartbeat(sessions, run_id, version):
                    pause_requested.set()
                    return
            except Exception:
                # 执行者失去租约后，先取消当前执行，防止继续处理任务。
                owner.cancel(ExecutionLost("任务心跳未能确认执行权"))
                return

    task = asyncio.create_task(pulse())
    try:
        yield check_active
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


def raise_if_lease_lost(exc: asyncio.CancelledError):
    """心跳中断不能当作用户取消或业务失败写回，留给巡检恢复。"""
    if exc.args and isinstance(exc.args[0], ExecutionLost):
        raise exc.args[0] from None


async def mark_terminated(sessions, run_id, version, status):
    async with sessions.begin() as session:
        await guard(session, run_id, version)
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status=status, finished_at=now()))
        await queue_terminal_notification(session, run_id)

async def pause_run(sessions, run_id, *, owner_id=None):
    """撤销当前执行权；Workflow 先显示 pausing，待旧执行收尾后再标 paused。"""
    redis_fence = None
    workflow_pause = False
    workflow_run = False
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id,
            processing_runs.c.owner_id == owner_id).with_for_update())).mappings().one_or_none()
        if row is None:
            raise RunNotFound(run_id)
        status = row["status"]
        workflow_run = row["config_snapshot"].get("execution", {}).get("resolved_mode") == "workflow"
        if status == "running" and row["summary"].get("progress", {}).get("phase") == "pausing":
            workflow_pause = workflow_run
            redis_fence = row["execution_version"] if workflow_pause else None
        elif status != "paused":
            if status not in ("queued", "running"):
                raise RunCannotPause(run_id)
            stamp = now()
            version = row["execution_version"] + 1
            parked_for_device = (workflow_run and
                                 row["summary"].get("progress", {}).get("phase") == "waiting_device")
            workflow_pause = workflow_run and status == "running" and not parked_for_device
            summary = row["summary"]
            if workflow_pause:
                # Existing DB transactions hold this same row lock, so they commit
                # before pausing becomes visible. New guards reject pausing immediately.
                version = row["execution_version"]
            progress = dict(summary.get("progress") or {}, version=version,
                            phase="pausing" if workflow_pause else "paused")
            summary = dict(summary, progress=progress)
            await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                status="running" if workflow_pause else "paused",
                lease_expires_at=(stamp + timedelta(seconds=LEASE_SECONDS)
                                  if workflow_pause else stamp),
                execution_version=version, summary=summary))
            if not workflow_run:
                await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id)
                    .values(status="paused", finished_at=None, termination_reason=None))
            # Preserve Workflow device job IDs and results for resume. The paused run
            # cannot issue new claims, while already claimed requests may return.
            if not workflow_run:
                await session.execute(delete(device_jobs).where(
                    device_jobs.c.run_id == run_id, device_jobs.c.result.is_(None)))
            redis_fence = version if workflow_run else None
        elif row["config_snapshot"].get("execution", {}).get("resolved_mode") == "workflow":
            redis_fence = row["execution_version"]
    if redis_fence is not None:
        from src.workflow.redis_streams import fence_workflow_run
        try:
            await fence_workflow_run(run_id, redis_fence,
                                     status="pausing" if workflow_pause else "paused")
        except Exception as exc:
            # MySQL already rejects stale DB commits; keep pausing visible until the
            # old worker unwinds or lease reconciliation completes the pause.
            log_event(logger, logging.ERROR, "workflow_pause_redis_fence_failed",
                      run_id=run_id, error_type=type(exc).__name__)
    return await require_run(sessions, run_id, owner_id=owner_id)


async def finish_pending_pause(sessions, run_id):
    """Called after the revoked worker has unwound all Workflow tasks and transactions."""
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id).with_for_update())).mappings().one_or_none()
        if (row is None or row["status"] != "running" or
                row["summary"].get("progress", {}).get("phase") != "pausing"):
            return False
        summary = row["summary"]
        version = row["execution_version"] + 1
        progress = dict(summary.get("progress") or {}, version=version, phase="paused")
        summary = dict(summary, progress=progress)
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status="paused", execution_version=version, lease_expires_at=now(), summary=summary))
        await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id)
            .values(status="paused", finished_at=None, termination_reason=None))
    if row is not None and row["status"] == "running":
        from src.workflow.redis_streams import fence_workflow_run
        try:
            await fence_workflow_run(run_id, version, status="paused")
        except Exception as exc:
            log_event(logger, logging.ERROR, "workflow_pause_redis_fence_failed",
                      run_id=run_id, error_type=type(exc).__name__)
    return True


async def cancel_run(sessions, run_id, *, owner_id=None):
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id, processing_runs.c.owner_id == owner_id).with_for_update())).mappings().one_or_none()
        if not row or row["status"] not in UNFINISHED_STATUSES:
            return False
        with span("api.cancel", run_id=run_id, kind=trace.SpanKind.SERVER):
            log_event(logging.getLogger(__name__), logging.INFO, "cancel_requested", run_id=run_id)
            await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                status="cancelled", finished_at=now(), execution_version=row["execution_version"] + 1))
            await queue_terminal_notification(session, run_id)
        await session.execute(update(task_outbox).where(task_outbox.c.run_id == run_id).values(workflow=None))
        await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id).values(
            status="cancelled", finished_at=now(), termination_reason="user_cancelled"))
        analysis_ids = select(analysis_sessions.c.id).where(analysis_sessions.c.run_id == run_id)
        await session.execute(update(analysis_model_calls).where(analysis_model_calls.c.session_id.in_(analysis_ids),
            analysis_model_calls.c.status == "running").values(status="interrupted", finished_at=now(),
                                                               trace_id=trace_id(run_id)))
        await session.execute(update(analysis_tool_calls).where(analysis_tool_calls.c.session_id.in_(analysis_ids),
            analysis_tool_calls.c.status.in_(("pending", "running"))).values(status="failed", finished_at=now(),
                                                                           trace_id=trace_id(run_id)))
        return True


async def load_run(sessions, run_id):
    """内部按已授权任务 ID 读取结果；HTTP 入口先通过 require_run 检查归属。"""
    async with sessions() as session:
        run = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id))).mappings().one_or_none()
        if not run or run["status"] in UNFINISHED_STATUSES:
            return None
        collection = CollectionResult()
        if run["collected_at"] is not None:
            sources = [CollectionSourceResult.model_validate(source) for source in run["source_results"]]
            collection = CollectionResult(
                items=await load_kept_news(session, run_id, run["owner_id"]),
                failures=[CollectionFailure.model_validate(failure) for failure in run["source_failures"]],
                empty_source_ids=[source.source_id for source in sources if source.status == "empty"],
                source_results=sources,
            )
        outcomes = await load_filter_outcomes(session, run_id)
    return PipelineResult(run_id=run_id, status=run["status"],
        collection=collection, outcomes=outcomes,
        errors=await errors_for(sessions, run_id), summary=run["summary"])


async def submit_run(sessions, snapshot, run_id=None, *, owner_id=None, limits=None):
    started = time_ns()
    run_id = run_id or uuid4()
    async with sessions.begin() as session:
        timestamp = now()
        created = (await session.execute(pg_insert(processing_runs).values(
            id=run_id, owner_id=owner_id, status="queued", execution_version=0,
            started_at=timestamp, lease_expires_at=timestamp,
            config_snapshot=snapshot, summary={}
        ).on_conflict_do_nothing().returning(processing_runs.c.id))).scalar_one_or_none()
        if created is not None:
            await check_admission(session, owner_id, limits)
            await session.execute(pg_insert(task_outbox).values(
                run_id=run_id, available_at=timestamp, pending_since=timestamp, dispatch_count=0))
        else:
            existing_owner = (await session.execute(select(processing_runs.c.owner_id).where(
                processing_runs.c.id == run_id))).scalar_one()
            if existing_owner != owner_id:
                raise RunNotFound(run_id)
    if created is not None:
        with span("api.submit", run_id=run_id, root=True, kind=trace.SpanKind.SERVER, start_time=started):
            pass
    return run_id


async def enqueue_followup(session, snapshot, run_id, *, owner_id, limits):
    """由追问事务持有父任务锁，在同一事务提交任务、配额核算和 Outbox。"""
    timestamp = now()
    await session.execute(pg_insert(processing_runs).values(id=run_id, owner_id=owner_id,
        status="queued", execution_version=0, started_at=timestamp,
        lease_expires_at=timestamp, config_snapshot=snapshot, summary={}))
    await check_admission(session, owner_id, limits)
    await session.execute(pg_insert(task_outbox).values(run_id=run_id,
        available_at=timestamp, pending_since=timestamp, dispatch_count=0))

async def resume_run(sessions, run_id, *, owner_id=None, limits=None):
    started = time_ns()
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id, processing_runs.c.owner_id == owner_id).with_for_update())).mappings().one_or_none()
        if row is None:
            return "missing"
        if row["status"] == "queued":
            return "queued"
        if row["collected_at"] is not None or row["status"] == "cancelled":
            return "terminal"
        timestamp = now()
        if row["status"] == "running" and row["lease_expires_at"] > timestamp:
            return "active"
        paused = row["status"] == "paused"
        if not paused and row["status"] not in ("failed", "running"):
            return "terminal"
        if row["config_snapshot"].get("execution", {}).get("resolved_mode") == "agent":
            state = (await session.execute(select(analysis_sessions).where(
                analysis_sessions.c.run_id == run_id))).mappings().one_or_none()
            limit = row["config_snapshot"]["analysis"]["limits"].get("max_resumes", 3)
            if state:
                if not paused and state["resume_count"] >= limit:
                    return "exhausted"
                active_until = row["lease_expires_at"] if paused else timestamp
                if state["deadline_at"] <= active_until or state["expires_at"] <= timestamp:
                    return "expired"
                if paused:
                    await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id)
                        .values(deadline_at=state["deadline_at"] + (timestamp - active_until)))
        version = row["execution_version"] + 1
        summary = row["summary"]
        if paused and (progress := summary.get("progress")):
            summary = dict(summary, progress=dict(progress, version=version, phase="processing"))
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status="queued", finished_at=None, lease_expires_at=timestamp,
            execution_version=version, summary=summary))
        await check_admission(session, owner_id, limits, resumed=True)
        outbox_update = {"available_at": timestamp, "pending_since": timestamp,
                         "dispatch_attempts": 0, "delivery_failed": False}
        if not paused:
            outbox_update["workflow"] = None
        await session.execute(pg_insert(task_outbox).values(
            run_id=run_id, available_at=timestamp, pending_since=timestamp, dispatch_count=0
        ).on_conflict_do_update(index_elements=[task_outbox.c.run_id], set_=outbox_update))
        if paused and row["config_snapshot"].get("execution", {}).get("resolved_mode") == "workflow":
            # Reuse the durable device request identity but clear stale claims and
            # extend its claim window after a potentially long user pause.
            await session.execute(update(device_jobs).where(
                device_jobs.c.run_id == run_id, device_jobs.c.result.is_(None)).values(
                    claim=None, expires_at=timestamp + timedelta(days=1)))
        await notify_workflow(session)
    with span("api.resume", run_id=run_id, start_time=started, kind=trace.SpanKind.SERVER):
        return "queued"

async def fail_unclaimed(sessions, run_id, error_type, *, expected_version):
    """配置加载等领取前错误也必须可查询，不能无限留在排队中。"""
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id).with_for_update())).mappings().one_or_none()
        if not row or row["execution_version"] != expected_version or not (row["status"] == "queued" or
                row["status"] == "running" and row["lease_expires_at"] <= now()):
            return
        error = ProcessingError(stage="run", error_type=error_type,
            reason="后台执行未能开始，请检查服务配置后恢复任务", key="worker_start")
        await insert_failure(session, failure_context(run_id, error))
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status="failed", finished_at=now(), execution_version=row["execution_version"] + 1))
        await queue_terminal_notification(session, run_id)


async def schedule_worker_retry(sessions, run_id, *, expected_version, max_retries=3):
    """Move a failed execution to a bounded retry while retaining durable Workflow state."""
    retry_delay = None
    new_version = None
    async with sessions.begin() as session:
        row = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id).with_for_update())).mappings().one_or_none()
        if (row is None or row["status"] != "failed" or
                row["execution_version"] != expected_version):
            return None
        retries = int(row["summary"].get("worker_retry_count", 0))
        if retries >= max_retries:
            return None
        retry_delay = min(5 * (2 ** retries), 60)
        timestamp = now()
        new_version = row["execution_version"] + 1
        progress = dict(row["summary"].get("progress") or {},
                        version=new_version, phase="processing")
        summary = dict(row["summary"], worker_retry_count=retries + 1, progress=progress)
        await session.execute(update(processing_runs).where(
            processing_runs.c.id == run_id).values(
                status="queued", execution_version=new_version, finished_at=None,
                lease_expires_at=timestamp, summary=summary))
        existing_outbox = await session.scalar(select(task_outbox.c.run_id).where(
            task_outbox.c.run_id == run_id))
        if existing_outbox:
            await session.execute(update(task_outbox).where(task_outbox.c.run_id == run_id).values(
                available_at=timestamp + timedelta(seconds=retry_delay), pending_since=timestamp,
                dispatch_attempts=0, delivery_failed=False))
        else:
            await session.execute(pg_insert(task_outbox).values(
                run_id=run_id, available_at=timestamp + timedelta(seconds=retry_delay),
                pending_since=timestamp, dispatch_count=0))
        from src.db.mysql import notify_workflow
        await notify_workflow(session)
    if new_version is not None and row["config_snapshot"].get("execution", {}).get("resolved_mode") == "workflow":
        from src.workflow.redis_streams import fence_workflow_run
        try:
            await fence_workflow_run(run_id, new_version, status="queued")
        except Exception as exc:
            log_event(logger, logging.ERROR, "workflow_retry_redis_fence_failed",
                      run_id=run_id, version=new_version, error_type=type(exc).__name__)
    return retry_delay


def _run_query():
    count = select(func.count()).select_from(processing_errors).where(
        processing_errors.c.run_id == processing_runs.c.id).correlate(processing_runs).scalar_subquery()
    return select(
        processing_runs, count.label("error_count"),
        processing_runs.c.config_snapshot["max_items"].as_integer().label("target"),
        func.left(func.coalesce(processing_runs.c.config_snapshot["analysis"]["question"].astext,
                                processing_runs.c.config_snapshot["filter"]["keyword"]["name"].astext), 96).label("task_title"),
        func.coalesce(processing_runs.c.config_snapshot["execution"]["task_type"].astext,
                      "workflow").label("task_type"),
        func.coalesce(processing_runs.c.config_snapshot["execution"]["resolved_mode"].astext,
                      "workflow").label("resolved_mode"),
        func.coalesce(task_outbox.c.dispatch_count, 0).label("dispatch_count"),
        func.coalesce(task_outbox.c.dispatch_attempts, 0).label("dispatch_attempts"),
        task_outbox.c.pending_since,
        task_outbox.c.available_at.label("next_dispatch_at"),
        task_outbox.c.delivery_failed
    ).outerjoin(task_outbox)


async def get_run_record(sessions, run_id, *, owner_id=None):
    async with sessions() as session:
        query = _run_query().where(processing_runs.c.id == run_id, processing_runs.c.owner_id == owner_id)
        row = (await session.execute(query)).mappings().one_or_none()
    return dict(row) if row is not None else None


async def get_run_execution(sessions, run_id):
    """后台调度内部读取；执行者从数据库恢复归属，不信任模型或客户端身份字段。"""
    async with sessions() as session:
        query = select(processing_runs.c.status, processing_runs.c.config_snapshot,
                       processing_runs.c.owner_id, processing_runs.c.execution_version).where(
            processing_runs.c.id == run_id,
        )
        return (await session.execute(query)).mappings().one_or_none()


async def list_run_records(sessions, *, status, limit, offset, owner_id=None, active_only=False):
    conditions = [processing_runs.c.owner_id == owner_id]
    if active_only:
        conditions.append(processing_runs.c.status.in_(UNFINISHED_STATUSES))
    if status is not None:
        conditions.append(processing_runs.c.status == status)
    query = _run_query().where(*conditions).order_by(processing_runs.c.started_at.desc(), processing_runs.c.id)
    count = select(func.count()).select_from(processing_runs).where(*conditions)
    return await fetch_page(sessions, query, count, limit=limit, offset=offset)


async def next_dispatch(session, timestamp, settings):
    """在本次投递尝试期间，锁住一条待处理的发件箱记录。"""
    phase = processing_runs.c.summary["progress"]["phase"].astext
    query = select(task_outbox.c.run_id).join(processing_runs).where(
        task_outbox.c.available_at <= timestamp,
        task_outbox.c.dispatch_attempts < settings.max_dispatch_attempts,
        or_(processing_runs.c.status != "queued",
            task_outbox.c.pending_since > timestamp - timedelta(seconds=settings.pending_timeout_seconds)),
        or_(processing_runs.c.status == "queued",
            (processing_runs.c.status == "running") & (processing_runs.c.lease_expires_at <= timestamp)
            & or_(phase.is_(None), phase != "pausing")),
    ).order_by(task_outbox.c.available_at, task_outbox.c.run_id)
    query = query.with_for_update(of=(processing_runs, task_outbox), skip_locked=True).limit(1)
    return (await session.execute(query)).scalar_one_or_none()


async def record_dispatch(session, run_id, *, timestamp, redispatch_seconds, failure,
                          redispatch_max_seconds=600):
    attempts = (await session.execute(select(task_outbox.c.dispatch_attempts).where(
        task_outbox.c.run_id == run_id))).scalar_one()
    delay = min(redispatch_max_seconds, redispatch_seconds * 2 ** min(attempts, 30))
    await session.execute(update(task_outbox).where(task_outbox.c.run_id == run_id).values(
        dispatch_count=task_outbox.c.dispatch_count + 1,
        dispatch_attempts=task_outbox.c.dispatch_attempts + 1,
        last_dispatched_at=timestamp,
        available_at=timestamp + timedelta(seconds=delay),
        delivery_failed=bool(failure),
    ))


async def lock_dispatcher(session):
    """跨进程串行化巡检与投递，事务结束自动释放；不阻塞其他领取者。"""
    from src.db.mysql import transaction_lock
    return await transaction_lock(session, 'dispatcher', wait=False)


class ReconcileResult(BaseModel):
    repaired: int = 0
    recovered: int = 0
    failed: int = 0


async def reconcile_runs(sessions, settings):
    """分批修复待处理任务；只回收过期执行权，不干预持有有效租约的 worker。"""
    result = ReconcileResult()
    redis_fences = []
    async with sessions.begin() as session:
        if not await lock_dispatcher(session):
            return result
        timestamp = now()
        deadline = timestamp - timedelta(seconds=settings.pending_timeout_seconds)
        query = select(processing_runs, task_outbox.c.run_id.label("outbox_id"),
            task_outbox.c.pending_since, task_outbox.c.dispatch_attempts,
            task_outbox.c.available_at).outerjoin(task_outbox).where(
                or_(processing_runs.c.status == "queued",
                    (processing_runs.c.status == "running") & (processing_runs.c.lease_expires_at <= timestamp)),
                or_(task_outbox.c.run_id.is_(None), processing_runs.c.status == "running",
                    task_outbox.c.pending_since <= deadline,
                    (task_outbox.c.dispatch_attempts >= settings.max_dispatch_attempts) &
                    (task_outbox.c.available_at <= timestamp)),
            ).order_by(processing_runs.c.started_at, processing_runs.c.id).with_for_update(
                of=processing_runs, skip_locked=True).limit(settings.reconcile_batch_size)
        for row in (await session.execute(query)).mappings():
            if row["outbox_id"] is None:
                await session.execute(pg_insert(task_outbox).values(run_id=row["id"],
                    available_at=timestamp, pending_since=row["started_at"], dispatch_count=0))
                result.repaired += 1
            if (row["status"] == "running" and
                    row["summary"].get("progress", {}).get("phase") == "pausing"):
                summary = row["summary"]
                version = row["execution_version"] + 1
                progress = dict(summary.get("progress") or {}, version=version, phase="paused")
                await session.execute(update(processing_runs).where(
                    processing_runs.c.id == row["id"]).values(
                        status="paused", execution_version=version, lease_expires_at=timestamp,
                        summary=dict(summary, progress=progress)))
                if row["config_snapshot"].get("execution", {}).get("resolved_mode") == "workflow":
                    redis_fences.append((row["id"], version, "paused"))
                result.recovered += 1
                continue
            pending_since = row["pending_since"] or row["started_at"]
            exhausted = ((row["dispatch_attempts"] or 0) >= settings.max_dispatch_attempts
                         and row["available_at"] <= timestamp)
            timed_out = row["status"] == "queued" and pending_since <= deadline
            if exhausted or timed_out:
                error_type = "PendingTimeout" if timed_out else "DispatchAttemptsExhausted"
                error = ProcessingError(stage="run", error_type=error_type,
                    reason="等待领取超时" if timed_out else "任务投递尝试次数已耗尽",
                    attempts=row["dispatch_attempts"] or 0, key="dispatch_policy")
                with span("outbox.exhausted", run_id=row["id"]):
                    await insert_failure(session, failure_context(row["id"], error))
                await session.execute(update(processing_runs).where(processing_runs.c.id == row["id"]).values(
                    status="failed", finished_at=timestamp, execution_version=row["execution_version"] + 1))
                await queue_terminal_notification(session, row["id"])
                await session.execute(update(analysis_sessions).where(
                    analysis_sessions.c.run_id == row["id"], analysis_sessions.c.status == "running").values(
                        status="failed", finished_at=timestamp, termination_reason="pending_timeout" if timed_out else "dispatch_exhausted"))
                analysis_ids = select(analysis_sessions.c.id).where(analysis_sessions.c.run_id == row["id"])
                await session.execute(update(analysis_model_calls).where(
                    analysis_model_calls.c.session_id.in_(analysis_ids), analysis_model_calls.c.status == "running"
                ).values(status="interrupted", finished_at=timestamp, retry_class="interrupted", trace_id=trace_id(row["id"])))
                # 未提交的只读工具保留待执行状态，显式恢复时仍可从检查点继续。
                await session.execute(update(analysis_tool_calls).where(
                    analysis_tool_calls.c.session_id.in_(analysis_ids), analysis_tool_calls.c.status == "running"
                ).values(status="pending"))
                result.failed += 1
            elif row["status"] == "running":
                version = row["execution_version"] + 1
                await session.execute(update(processing_runs).where(processing_runs.c.id == row["id"]).values(
                    status="queued", lease_expires_at=timestamp, execution_version=version))
                await session.execute(update(task_outbox).where(task_outbox.c.run_id == row["id"]).values(
                    pending_since=timestamp))
                if row["config_snapshot"].get("execution", {}).get("resolved_mode") == "workflow":
                    redis_fences.append((row["id"], version, "queued"))
                result.recovered += 1
    if redis_fences:
        from src.workflow.redis_streams import fence_workflow_run
        for run_id, version, status in redis_fences:
            try:
                await fence_workflow_run(run_id, version, status=status)
            except Exception as exc:
                log_event(logger, logging.ERROR, "workflow_recovery_redis_fence_failed",
                          run_id=run_id, version=version, error_type=type(exc).__name__)
    return result


class RunNotFound(LookupError):
    """请求的任务不存在。"""


class RunResultUnavailable(RuntimeError):
    """任务尚未结束，或已经恢复执行。"""


class RunCannotCancel(RuntimeError):
    """任务已经结束。"""


class RunCannotPause(RuntimeError):
    """任务已经结束。"""


async def require_run(sessions, run_id, *, owner_id=None):
    row = await get_run_record(sessions, run_id, owner_id=owner_id)
    if row is None:
        raise RunNotFound(run_id)
    return row


async def get_completed_result(sessions, run_id, *, owner_id=None):
    row = await require_run(sessions, run_id, owner_id=owner_id)
    if row["status"] in UNFINISHED_STATUSES:
        raise RunResultUnavailable("任务尚未结束，请继续查询状态")
    if row["resolved_mode"] == "agent":
        from src.analysis.service import analysis_result
        return await analysis_result(sessions, run_id, run=row, owner_id=owner_id)
    result = await load_run(sessions, run_id)
    if result is None:
        raise RunResultUnavailable("任务已恢复执行，请继续查询状态")
    return result


async def get_run_failures(sessions, run_id, *, limit, offset, owner_id=None):
    await require_run(sessions, run_id, owner_id=owner_id)
    return await list_failures(sessions, run_id, limit=limit, offset=offset)


async def request_cancellation(sessions, run_id, *, owner_id=None):
    row = await require_run(sessions, run_id, owner_id=owner_id)
    if row["status"] != "cancelled" and not await cancel_run(sessions, run_id, owner_id=owner_id):
        raise RunCannotCancel(run_id)
    return await require_run(sessions, run_id, owner_id=owner_id)


async def delete_runs(sessions, run_ids, *, owner_id=None):
    """幂等删除本人任务；先撤销活动任务执行权，保留业务资讯与报告。

    返回实际删除的任务 ID 列表。跨用户存在的任务直接视为不存在并拒绝，不泄露归属。
    """
    ids = list(dict.fromkeys(run_ids))
    if not ids:
        return []
    async with sessions() as session:
        existing = (await session.execute(select(
            processing_runs.c.id, processing_runs.c.owner_id
        ).where(processing_runs.c.id.in_(ids)))).mappings().all()
    for row in existing:
        if row["owner_id"] != owner_id:
            raise RunNotFound(row["id"])
    existing_ids = {row["id"] for row in existing}
    if not existing_ids:
        return []

    # 任务报告在删除前按现有渲染器冻结，之后仍按原任务 ID 按归属读取。
    archived = {}
    from src.reports.render import get_analysis_report
    for run_id in existing_ids:
        try:
            archived[run_id] = await get_analysis_report(sessions, run_id, owner_id=owner_id)
        except Exception as exc:
            log_event(logger, logging.WARNING, "report_archive_skipped", run_id=run_id,
                      error_type=type(exc).__name__)
            continue

    async with sessions() as session:
        statuses = (await session.execute(select(
            processing_runs.c.id, processing_runs.c.status
        ).where(processing_runs.c.id.in_(existing_ids)))).all()
    for run_id, status in statuses:
        if status in UNFINISHED_STATUSES:
            # 取消会递增执行版本并清理 Outbox/检查点运行态；旧 Worker 无法再提交。
            await cancel_run(sessions, run_id, owner_id=owner_id)

    deleted = []
    session_ids = []
    async with sessions.begin() as session:
        rows = (await session.execute(select(
            processing_runs.c.id, processing_runs.c.status
        ).where(processing_runs.c.id.in_(existing_ids),
                processing_runs.c.owner_id == owner_id).with_for_update())).mappings().all()
        actual_ids = [row["id"] for row in rows]
        if not actual_ids:
            return []
        session_ids = list((await session.execute(select(analysis_sessions.c.id).where(
            analysis_sessions.c.run_id.in_(actual_ids)))).scalars().all())
        for run_id, html in archived.items():
            if run_id not in actual_ids:
                continue
            values = {"owner_id": owner_id, "html": html, "generated_at": now()}
            await session.execute(pg_insert(report_archives).values(run_id=run_id, **values)
                .on_conflict_do_update(index_elements=[report_archives.c.run_id], set_=values))
        if session_ids:
            await session.execute(delete(analysis_tool_calls).where(
                analysis_tool_calls.c.session_id.in_(session_ids)))
            await session.execute(delete(analysis_model_calls).where(
                analysis_model_calls.c.session_id.in_(session_ids)))
            await session.execute(delete(analysis_messages).where(
                analysis_messages.c.session_id.in_(session_ids)))
            await session.execute(delete(analysis_sessions).where(
                analysis_sessions.c.id.in_(session_ids)))
        await session.execute(delete(processing_errors).where(processing_errors.c.run_id.in_(actual_ids)))
        await session.execute(delete(task_outbox).where(task_outbox.c.run_id.in_(actual_ids)))
        await session.execute(delete(device_jobs).where(device_jobs.c.run_id.in_(actual_ids)))
        await session.execute(delete(report_reviews).where(report_reviews.c.run_id.in_(actual_ids)))
        await session.execute(delete(collection_observations).where(
            collection_observations.c.run_id.in_(actual_ids)))
        # 资讯继续保留，仅解除对已删除任务的引用。
        await session.execute(update(news_items).where(news_items.c.last_run_id.in_(actual_ids))
            .values(last_run_id=None))
        await session.execute(delete(processing_runs).where(
            processing_runs.c.id.in_(actual_ids), processing_runs.c.owner_id == owner_id))
        deleted = actual_ids

    from src.analysis.candidate_cache import CandidateCache, PayloadCache, CACHE_UNAVAILABLE
    from src.analysis.checkpoint import AgentCheckpoint, CheckpointUnavailable
    for session_id in session_ids:
        try:
            await CandidateCache(session_id).clear()
        except CACHE_UNAVAILABLE as exc:
            log_event(logger, logging.WARNING, "candidate_cache_cleanup_failed",
                      error_type=type(exc).__name__)
    for run_id in deleted:
        try:
            # 尚未启动的追问也有 Redis 种子，但还没有 analysis_sessions 行。
            await AgentCheckpoint(uuid5(NAMESPACE_URL, f"{run_id}:analysis")).clear()
        except CheckpointUnavailable:
            log_event(logger, logging.WARNING, "agent_checkpoint_cleanup_failed", run_id=run_id)
        try:
            await PayloadCache(run_id).clear()
        except CACHE_UNAVAILABLE as exc:
            log_event(logger, logging.WARNING, "device_cache_cleanup_failed", error_type=type(exc).__name__)
    return deleted
