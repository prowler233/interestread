"""HTTP 接口。通过 schemas 校验请求和响应，处理认证、任务操作和资讯查询。"""
import secrets
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from src.service.extraction_service import InvalidRunSettings, schedule_extraction
from src.agent.models import AnalysisResult
from src.service.news_service import (
    NewsNotFound,
    get_news_history,
    list_news as list_news_records,
    require_news_item,
)
from src.service.run_service import (
    RunCannotCancel,
    RunNotFound,
    RunResultUnavailable,
    get_completed_result,
    get_run_failures,
    list_run_records,
    request_cancellation,
    require_run,
    resume_run,
)
from src.schemas import (
    ErrorRead, FilterStatus, NewsRead, ObservationRead, Page, PipelineResult, RunAccepted,
    RunCreate, RunRead, RunStatus,
)


bearer = HTTPBearer(auto_error=False)

async def authenticate(request: Request, credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]):
    settings = request.app.state.api_settings
    if settings.auth_enabled and (credentials is None or not secrets.compare_digest(
            credentials.credentials.encode(), settings.key.get_secret_value().encode())):
        raise HTTPException(401, "缺少或无效的 API 密钥", headers={"WWW-Authenticate": "Bearer"})

router = APIRouter(prefix="/api", dependencies=[Depends(authenticate)])
Limit = Annotated[int, Query(ge=1, le=100)]
Offset = Annotated[int, Query(ge=0)]

async def get_run(request, run_id):
    try:
        row = await require_run(request.app.state.sessions, run_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    return {**row, "run_id": row["id"]}

def accepted(run_id, status, *, task_type="workflow", resolved_mode="workflow"):
    return RunAccepted(run_id=run_id, status=status, task_type=task_type, resolved_mode=resolved_mode,
                       status_url=f"/api/runs/{run_id}",
                       result_url=f"/api/runs/{run_id}/result")

@router.post("/runs", response_model=RunAccepted, status_code=202, tags=["任务"])
async def create_run(request: Request, response: Response, body: RunCreate = RunCreate()):
    try:
        row = await schedule_extraction(request.app.state.sessions, body)
    except InvalidRunSettings:
        raise HTTPException(422, "请求参数或服务器业务配置无效，请检查来源、关键词和模型配置") from None
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    response.headers["Location"] = f"/api/runs/{row['id']}"
    return accepted(row["id"], row["status"], task_type=row["task_type"], resolved_mode=row["resolved_mode"])

@router.get("/runs", response_model=Page[RunRead], tags=["任务"])
async def list_runs(request: Request, status: RunStatus | None = None, limit: Limit = 20, offset: Offset = 0):
    page = await list_run_records(request.app.state.sessions, status=status, limit=limit, offset=offset)
    for row in page["items"]:
        row["run_id"] = row["id"]
    return page

@router.get("/runs/{run_id}", response_model=RunRead, tags=["任务"])
async def run_status(request: Request, run_id: UUID):
    return await get_run(request, run_id)

@router.get("/runs/{run_id}/result", response_model=PipelineResult | AnalysisResult, tags=["任务"])
async def run_result(request: Request, run_id: UUID):
    try:
        return await get_completed_result(request.app.state.sessions, run_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    except RunResultUnavailable as error:
        raise HTTPException(409, str(error), headers={"Retry-After": "2"}) from None

@router.get("/runs/{run_id}/errors", response_model=Page[ErrorRead], tags=["任务"])
async def run_errors(request: Request, run_id: UUID, limit: Limit = 20, offset: Offset = 0):
    try:
        return await get_run_failures(request.app.state.sessions, run_id, limit=limit, offset=offset)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None

@router.post("/runs/{run_id}/cancel", response_model=RunRead, tags=["任务"])
async def cancel(request: Request, run_id: UUID):
    try:
        row = await request_cancellation(request.app.state.sessions, run_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    except RunCannotCancel:
        raise HTTPException(409, "任务已经结束，不能取消") from None
    return {**row, "run_id": row["id"]}

@router.post("/runs/{run_id}/resume", response_model=RunAccepted, status_code=202, tags=["任务"])
async def resume(request: Request, run_id: UUID):
    state = await resume_run(request.app.state.sessions, run_id)
    if state == "missing":
        raise HTTPException(404, "任务不存在")
    if state == "active":
        raise HTTPException(409, "任务仍持有有效执行权，无需恢复")
    if state == "terminal":
        raise HTTPException(409, "任务已提交结果或已取消；重新处理请创建新任务")
    if state == "exhausted":
        raise HTTPException(409, "任务恢复次数已耗尽，请检查配置及错误记录后创建新任务")
    row = await require_run(request.app.state.sessions, run_id)
    return accepted(run_id, "queued", task_type=row["task_type"], resolved_mode=row["resolved_mode"])

@router.get("/runs/{run_id}/analysis/trace", tags=["分析"])
async def analysis_trace(request: Request, run_id: UUID,
                         kind: Literal["messages", "model_calls", "tool_calls"] = "messages",
                         limit: Limit = 20, offset: Offset = 0):
    from src.service.analysis_service import analysis_trace as load_trace
    try:
        return await load_trace(request.app.state.sessions, run_id, kind, limit=limit, offset=offset)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None

@router.get("/news", response_model=Page[NewsRead], tags=["资讯"])
async def list_news(request: Request, status: FilterStatus | None = "kept", source_id: str | None = None,
                    q: Annotated[str | None, Query(min_length=1, max_length=200)] = None,
                    limit: Limit = 20, offset: Offset = 0):
    return await list_news_records(request.app.state.sessions, status=status, source_id=source_id,
                                   q=q, limit=limit, offset=offset)

@router.get("/news/{news_item_id}", response_model=NewsRead, tags=["资讯"])
async def news_detail(request: Request, news_item_id: UUID):
    try:
        return await require_news_item(request.app.state.sessions, news_item_id)
    except NewsNotFound:
        raise HTTPException(404, "资讯不存在") from None

@router.get("/news/{news_item_id}/observations", response_model=Page[ObservationRead], tags=["资讯"])
async def history(request: Request, news_item_id: UUID, source_id: str | None = None,
                  limit: Limit = 20, offset: Offset = 0):
    try:
        return await get_news_history(request.app.state.sessions, news_item_id, source_id=source_id,
                                      limit=limit, offset=offset)
    except NewsNotFound:
        raise HTTPException(404, "资讯不存在") from None

# 事件路由复用现有路由器的认证依赖。
from src.schemas import EventCreate, EventRefresh
from src.service import event_service


@router.post("/events", status_code=202, tags=["事件"])
async def create_event(request: Request, response: Response, body: EventCreate):
    try:
        event_id, run_id = await event_service.create_event(request.app.state.sessions, body)
    except NewsNotFound:
        raise HTTPException(404, "资讯不存在") from None
    except (ValueError, OSError):
        raise HTTPException(422, "事件参数或 AI 配置无效") from None
    response.headers["Location"] = f"/api/events/{event_id}"
    return {"event_id": event_id, **accepted(run_id, "queued").model_dump(),
            "result_url": f"/api/events/{event_id}"}


@router.get("/events", tags=["事件"])
async def events_list(request: Request, limit: Limit = 20, offset: Offset = 0):
    return await event_service.list_events(request.app.state.sessions, limit, offset)


@router.get("/events/{event_id}", tags=["事件"])
async def event_detail(request: Request, event_id: UUID):
    try:
        return await event_service.event_detail(request.app.state.sessions, event_id)
    except event_service.EventNotFound:
        raise HTTPException(404, "事件不存在") from None


@router.post("/events/{event_id}/refresh", status_code=202, tags=["事件"])
async def refresh_event(request: Request, event_id: UUID, body: EventRefresh = EventRefresh()):
    try:
        run_id = await event_service.refresh_event(request.app.state.sessions, event_id, body.run_id)
    except event_service.EventNotFound:
        raise HTTPException(404, "事件不存在") from None
    except event_service.EventConflict as exc:
        raise HTTPException(409, str(exc)) from None
    return {**accepted(run_id, "queued").model_dump(), "result_url": f"/api/events/{event_id}"}
