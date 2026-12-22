"""接收各阶段上报的错误，将业务计数与 Trace 关联写入 processing_errors。

记录器负责去重、暂存写入失败的记录，并在最终提交前尝试补存。"""
from datetime import datetime
import logging
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, computed_field
from src.contracts.errors import ErrorCode, ErrorInfo, classify_failure, error_info
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert

from src.db.database import ExecutionLost, fetch_page, guard, now
from src.db.tables import processing_errors
from src.telemetry.tracing import annotate_span, log_event, trace_id

logger = logging.getLogger(__name__)

# 这些 stage 的 ProcessingError 归入“整源失败”；其余归入“处理异常”。
SOURCE_FAILURE_STAGES = frozenset({"fetch", "parse", "search"})


class ProcessingError(BaseModel):
    stage: Literal["fetch", "parse", "search", "filter", "content",
                   "enrich", "statistics", "store", "run"]
    source_id: str | None = None
    item_positions: list[int] = Field(default_factory=list)
    error_type: str
    reason: str
    attempts: int = 1
    http_status: int | None = None
    key: str = ""
    error_code: ErrorCode | None = None


class ErrorRead(BaseModel):
    """SQL 仅保留业务失败记录及 Trace 关联。"""
    id: UUID = Field(default_factory=uuid4)
    run_id: UUID
    stage: str
    source_id: str | None = None
    attempts: int = 1
    error_count: int = 1
    trace_id: str = ""
    occurred_at: datetime
    error_code: str = ErrorCode.UNKNOWN

    @computed_field
    @property
    def error(self) -> ErrorInfo:
        code = self.error_code
        if code == ErrorCode.UNKNOWN:
            code = classify_failure("", self.stage)
        return error_info(code)


async def insert_failure(session, error):
    """使用调用方的事务和执行权校验结果写入一条错误记录。"""
    await session.execute(insert(processing_errors).values(**error.model_dump(exclude={"error"})).on_conflict_do_nothing())


def _query(run_id):
    c = processing_errors.c
    return select(processing_errors).where(c.run_id == run_id).order_by(c.occurred_at, c.stage, c.id)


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
    code = error.error_code or classify_failure(error.error_type, error.stage,
                                               error.http_status, error.key, error.reason)
    annotate_span(stage=stage, source_id=error.source_id, http_status=error.http_status,
                  attempts=error.attempts, error_type=error.error_type, error_code=str(code), failed=True)
    from src.telemetry.transport import record
    uid = uuid4()
    record({"exception.type": error.error_type, "exception.message": error.reason}, run_id=run_id,
           event_id=uid, name="business.failure", metadata={"stage": stage, "source_id": error.source_id,
                                                        "error_code": str(code),
                                                        "attempts": error.attempts, "http.response.status_code": error.http_status})
    log_event(logger, logging.WARNING, "pipeline.failure", run_id=run_id, stage=stage,
              source_id=error.source_id, error_type=error.error_type, error_code=str(code), attempts=error.attempts)
    return ErrorRead(id=uid, run_id=run_id, stage=stage, source_id=error.source_id,
                     attempts=error.attempts, trace_id=trace_id(run_id), occurred_at=stamp,
                     error_code=code)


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
                      stage=error.stage)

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
        unique = {e.id: e for e in [*persisted, *self.errors]}
        return list(unique.values()), error_store_failed


def business_record(value, tid):
    """清理运行检查点中的技术字段，保留状态、配额、计数及控制决策。"""
    if isinstance(value, list):
        return [business_record(item, tid) for item in value]
    if not isinstance(value, dict):
        return value
    technical = bool(value.get("error_type") or value.get("error_reason") or value.get("exception.type") or (value.get("error") and value.get("message")))
    removed = {"error_type", "error_reason", "exception.type", "exception.message", "exception.stacktrace",
               "stacktrace", "traceback", "http_status", "span_id", "duration_ms"}
    if technical:
        removed |= {"reason", "message", "context", "duration_ms"}
    result = {key: business_record(item, tid) for key, item in value.items() if key not in removed}
    if technical:
        result.setdefault("trace_id", tid)
        if value.get("error"):
            result["error"] = "tool_failed"
        if value.get("error_type") in ("OpenCliAuthError", "OpenCliCommandUnavailable", "OpenCliConnectionUnavailable"):
            result["stop_source"] = True
    if "disabled" in result:
        result["disabled"] = bool(result["disabled"])
    return result


def retry_class(error, status, usage=None):
    """恢复执行只需要重试策略类别，不需要技术异常类型。"""
    if (usage or {}).get("http_status") in (401, 403):
        return "access_denied"
    if error == "ContextOverflow":
        return "context_limit"
    if error == "CompletionIssue":
        return "completion_check"
    if (error or "").startswith("Permanent:"):
        return "permanent"
    return {"invalid": "format", "failed": "transient", "interrupted": "interrupted"}.get(status)
