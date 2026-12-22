"""个人 Workflow 的设备交接。设备批次版本跨唤醒稳定，执行权每次交接失效。"""
from contextvars import ContextVar
from uuid import UUID

from sqlalchemy import delete, select, update, text
from sqlalchemy.dialects.postgresql import insert

from src.db.database import guard, now
from src.db.tables import device_jobs, processing_runs, task_outbox
from src.telemetry.tracing import span, trace_id
from src.tasks.failures import business_record

current_stage = ContextVar("workflow_stage", default=None)


class DevicePending(Exception):
    """已投递或等待空闲设备槽位，本阶段无需占用 Celery 进程。"""


class WorkflowStage:
    def __init__(self, state, version, rows, concurrency):
        self.state = state or {}
        self.generation = self.state.get("generation", version)
        self.prior = self.state.get("jobs", {})
        self.rows = {str(row["id"]): row for row in rows}
        self.pending = {}
        self.deferred = []
        self.body_slots = concurrency - sum(
            row["capability"] == "fetch_url" and row["result"] is None and row["expires_at"] > now()
            for row in rows)
        self.search = self.state.get("search", {})
        self.collection = {}

    @classmethod
    async def load(cls, sessions, run_id, version, concurrency):
        async with sessions.begin() as session:
            await guard(session, run_id, version)
            state = await session.scalar(select(task_outbox.c.workflow).where(task_outbox.c.run_id == run_id))
            rows = []
            if not state:
                # 首次派发之前固定设备代次。创建请求后、交接前进程崩溃也能复用原请求。
                await session.execute(insert(task_outbox).values(
                    run_id=run_id, available_at=now(), pending_since=now(), dispatch_count=0,
                    workflow={"generation": version}).on_conflict_do_update(
                        index_elements=[task_outbox.c.run_id], set_={"workflow": {"generation": version}}))
            elif "jobs" in state:
                ids = [UUID(uid) for uid in state["jobs"].values()]
                j = device_jobs.c
                rows = (await session.execute(select(j.id, j.result, j.expires_at, j.capability).where(
                    j.run_id == run_id, j.version == state["generation"], j.id.in_(ids)))).mappings().all()
        generation = state.get("generation", version) if state else version
        from src.analysis.candidate_cache import PayloadCache
        results = await PayloadCache.resolve_many(row["result"] for row in rows)
        rows = [{**row, "result": result} for row, result in zip(rows, results, strict=True)]
        return cls(state if state and "started" in state else None, generation, rows, concurrency)

    def result(self, key, *, body=False):
        """只解析当前检查点登记的回传。丢失和过期按原来源失败路径结算。"""
        if key not in self.prior:
            if body:
                if self.body_slots <= 0:
                    raise DevicePending
                self.body_slots -= 1
            return None
        uid = self.prior[key]
        row = self.rows.get(uid)
        if row is None:
            raise ValueError("设备请求已撤销")
        if row["result"] is not None:
            return row["result"]
        if row["expires_at"] <= now():
            raise TimeoutError("本机设备未及时返回")
        self.defer(key, uid)

    def defer(self, key, uid):
        self.pending[key] = str(uid)
        raise DevicePending(str(uid))

    async def park(self, sessions, run_id, version, progress, state):
        """持有父行锁复查回传，封闭结果先于让出到达的竞态。"""
        with span("workflow.handoff"):
            async with sessions.begin() as session:
                run = await guard(session, run_id, version)
                stamp = now()
                ids = [UUID(uid) for uid in self.pending.values()]
                j = device_jobs.c
                # 已达全局条数上限或来源被撤回后，不再允许设备领取被跳过的请求。
                await session.execute(delete(device_jobs).where(
                    j.run_id == run_id, j.version == self.generation, j.result.is_(None), j.id.not_in(ids)))
                rows = (await session.execute(select(j.expires_at).where(
                    j.run_id == run_id, j.id.in_(ids), j.version == self.generation,
                    j.result.is_(None), j.expires_at > stamp))).scalars().all()
                waiting = bool(ids) and len(rows) == len(ids)
                deadline = min(rows) if waiting else stamp
                state.update(generation=self.generation, jobs=self.pending, bodies=self.deferred,
                             search=self.search, parked_at=stamp.isoformat())
                progress = dict(progress, version=version + 1,
                                phase="waiting_device" if waiting else "processing")
                await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                    status="running" if waiting else "queued", execution_version=version + 1,
                    lease_expires_at=deadline, summary={**run["summary"], "progress": progress}))
                await session.execute(update(task_outbox).where(task_outbox.c.run_id == run_id).values(
                    workflow=business_record(state, trace_id(run_id)), dispatch_attempts=0, pending_since=deadline,
                    available_at=deadline, delivery_failed=False))
                if not waiting:
                    await session.execute(text("NOTIFY interestread_workflow"))


async def wake_workflow(session, run_id):
    """与设备结果同事务唤醒；连续回传合并在同一条 Outbox 中。"""
    r = processing_runs.c
    progress = r.summary["progress"]
    stamp = now()
    woke = await session.scalar(update(processing_runs).where(
        r.id == run_id, r.status == "running",
        progress["phase"].astext == "waiting_device",
        progress["version"].as_integer() == r.execution_version,
    ).values(status="queued", lease_expires_at=stamp).returning(r.id))
    if woke:
        await session.execute(update(task_outbox).where(task_outbox.c.run_id == run_id).values(
            available_at=stamp, pending_since=stamp))
        await session.execute(text("NOTIFY interestread_workflow"))
