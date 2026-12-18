"""接收各阶段上报的错误，将错误明细独立写入 processing_errors。

记录器负责去重、暂存写入失败的记录，并在最终提交前尝试补存。"""
from datetime import datetime
import logging
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert

from src.db.database import ExecutionLost, fetch_page, guard, now
from src.db.tables import processing_errors
from src.tracing import annotate_span, log_event, redact

logger = logging.getLogger(__name__)

# 这些 stage 的 ProcessingError 归入“整源失败”；其余归入“处理异常”。
SOURCE_FAILURE_STAGES = frozenset({"fetch", "parse", "search"})


class ProcessingError(BaseModel):
    stage: Literal["fetch", "parse", "search", "filter", "content", "semantic",
                   "enrich", "statistics", "store", "run"]
    source_id: str | None = None
    item_positions: list[int] = Field(default_factory=list)
    error_type: str
    reason: str
    attempts: int = 1
    http_status: int | None = None
    key: str = ""


class ErrorRead(BaseModel):
    """长期保留的错误；采集上下文只在本轮处理时使用。"""
    run_id: UUID
    stage: str
    error_type: str
    reason: str
    occurred_at: datetime


async def insert_failure(session, error):
    """使用调用方的事务和执行权校验结果写入一条错误记录。"""
    await session.execute(insert(processing_errors).values(**error.model_dump()).on_conflict_do_nothing())


def _query(run_id):
    c = processing_errors.c
    return select(processing_errors).where(c.run_id == run_id).order_by(c.occurred_at, c.stage, c.error_type)


async def errors_for(sessions, run_id):
    async with sessions() as session:
        rows = (await session.execute(_query(run_id))).mappings()
        return [ErrorRead.model_validate(row) for row in rows]


async def list_failures(sessions, run_id, *, limit, offset):
    condition = processing_errors.c.run_id == run_id
    query = _query(run_id)
    count = select(func.count()).select_from(processing_errors).where(condition)
    return await fetch_page(sessions, query, count, limit=limit, offset=offset)


async def save_run_failure(sessions, run_id, version, error):
    if isinstance(error, ProcessingError):
        error = failure_context(run_id, error)
    if error.run_id != run_id:
        raise ValueError("错误记录与父任务不一致")
    async with sessions.begin() as session:
        await guard(session, run_id, version)
        await insert_failure(session, error)


def failure_context(run_id, error):
    """首次报告时记录时间和关联标识，补存时不重复发出错误事件。"""
    stamp = now()
    stage = error.key if error.stage == "run" and error.key else error.stage
    annotate_span(stage=stage, source_id=error.source_id, http_status=error.http_status,
                  attempts=error.attempts, error_type=error.error_type, failed=True)
    reason = error.reason
    if error.source_id and not reason.startswith(f"来源 {error.source_id}"):
        # processing_errors 保持精简五字段，同时把来源写入可读原因，避免丢失来源。
        reason = f"来源 {error.source_id}：{reason}"
    reason = redact(reason)[:300]
    log_event(logger, logging.WARNING, "pipeline.failure", run_id=run_id, stage=stage,
              source_id=error.source_id, error_type=error.error_type, attempts=error.attempts)
    return ErrorRead(run_id=run_id, stage=stage, error_type=error.error_type, reason=reason,
                     occurred_at=stamp)


class RunFailureRecorder:
    def __init__(self, sessions, run_id, version):
        self.sessions = sessions
        self.run_id = run_id
        self.version = version
        self.started_at = now()
        self.errors = []
        self.pending = []

    async def report(self, error):
        error = failure_context(self.run_id, error)
        self.errors.append(error)
        try:
            await save_run_failure(self.sessions, self.run_id, self.version, error)
        except ExecutionLost:
            raise
        except Exception:
            self.pending.append(error)
            log_event(logger, logging.ERROR, "error_record_not_saved", run_id=self.run_id,
                      stage=error.stage, error_type=error.error_type)

    async def summarize(self):
        # 提交业务数据前，再次尝试保存之前写入失败的独立错误记录。
        for error in list(self.pending):
            try:
                await save_run_failure(self.sessions, self.run_id, self.version, error)
                self.pending.remove(error)
            except ExecutionLost:
                raise
            except Exception:
                pass
        error_store_failed = bool(self.pending)
        try:
            persisted = await errors_for(self.sessions, self.run_id)
        except Exception:
            persisted = []
            error_store_failed = True
        # 旧执行尝试遗留的错误仍保留在错误表供追踪，但不能让恢复成功的新一轮被标为 partial。
        persisted = [error for error in persisted if error.occurred_at >= self.started_at]
        unique = {(e.occurred_at, e.stage, e.error_type): e for e in [*persisted, *self.errors]}
        return list(unique.values()), error_store_failed
