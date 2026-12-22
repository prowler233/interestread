"""任务创建、状态、结果、暂停恢复和错误查询接口。"""
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request, Response

from src.analysis.agent.models import AnalysisResult
from src.api.auth import Limit, Offset, authenticate
from src.contracts.schemas import (
    ErrorRead, Page, PipelineResult, RunAccepted, RunCreate,
    RunDeleteRequest, RunDeleteResult, RunRead, RunStatus,
)
from src.workflow.pipeline import InvalidRunSettings, schedule_extraction
from src.tasks.runs import (
    RunCannotCancel, RunCannotPause, RunNotFound, RunResultUnavailable, delete_runs,
    get_completed_result, get_run_failures, list_run_records, pause_run, request_cancellation,
    require_run, resume_run,
)


router = APIRouter(dependencies=[Depends(authenticate)])


async def get_run(request, run_id):
    try:
        row = await require_run(request.app.state.sessions, run_id, owner_id=request.state.owner_id)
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
        row = await schedule_extraction(request.app.state.sessions, body, owner_id=request.state.owner_id,
                                        limits=request.app.state.api_settings)
    except InvalidRunSettings as error:
        raise HTTPException(422, str(error)) from None
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    response.headers["Location"] = f"/api/runs/{row['id']}"
    result = accepted(row["id"], row["status"], task_type=row["task_type"], resolved_mode=row["resolved_mode"])
    response.headers["X-Trace-ID"] = result.trace_id
    return result

@router.get("/runs", response_model=Page[RunRead], tags=["任务"])
async def list_runs(request: Request, status: RunStatus | None = None, limit: Limit = 20, offset: Offset = 0,
                    active_only: bool = False):
    page = await list_run_records(request.app.state.sessions, status=status, limit=limit, offset=offset, active_only=active_only,
                                  owner_id=request.state.owner_id)
    for row in page["items"]:
        row["run_id"] = row["id"]
    return page


@router.get("/runs/{run_id}", response_model=RunRead, tags=["任务"])
async def run_status(request: Request, run_id: UUID):
    return await get_run(request, run_id)


@router.delete("/runs/{run_id}", status_code=204, tags=["任务"])
async def remove_run(request: Request, run_id: UUID):
    """删除本人任务及其执行记录；活动任务先取消并撤销执行权。"""
    try:
        await delete_runs(request.app.state.sessions, [run_id], owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    return Response(status_code=204, headers={"Cache-Control": "no-store"})


@router.delete("/runs", response_model=RunDeleteResult, tags=["任务"])
@router.post("/runs/delete", response_model=RunDeleteResult, tags=["任务"])
@router.post("/runs/batch-delete", response_model=RunDeleteResult, tags=["任务"])
async def remove_runs(request: Request, body: RunDeleteRequest):
    try:
        deleted = await delete_runs(
            request.app.state.sessions, body.run_ids, owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    return {"deleted": deleted}


@router.get("/runs/{run_id}/result", response_model=PipelineResult | AnalysisResult, tags=["任务"])
async def run_result(request: Request, run_id: UUID):
    try:
        return await get_completed_result(request.app.state.sessions, run_id, owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    except RunResultUnavailable as error:
        raise HTTPException(409, str(error), headers={"Retry-After": "2"}) from None


@router.get("/runs/{run_id}/diagnostics", tags=["任务"])
async def diagnostics(request: Request, response: Response, run_id: UUID, limit: Limit = 20, offset: Offset = 0):
    """按时间倒序查看异常，包括重试后已经恢复的记录。"""
    from src.tasks.diagnostics import run_diagnostics
    response.headers["Cache-Control"] = "no-store"
    try:
        return await run_diagnostics(request.app.state.sessions, run_id,
                                     owner_id=request.state.owner_id, limit=limit, offset=offset)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None


@router.get("/runs/{run_id}/errors", response_model=Page[ErrorRead], tags=["任务"])
async def run_errors(request: Request, run_id: UUID, limit: Limit = 20, offset: Offset = 0):
    try:
        return await get_run_failures(request.app.state.sessions, run_id, limit=limit, offset=offset,
                                      owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None

@router.post("/runs/{run_id}/cancel", response_model=RunRead, tags=["任务"])
async def cancel(request: Request, run_id: UUID):
    try:
        row = await request_cancellation(request.app.state.sessions, run_id, owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    except RunCannotCancel:
        raise HTTPException(409, "任务已经结束，不能取消") from None
    return {**row, "run_id": row["id"]}

@router.post("/runs/{run_id}/pause", response_model=RunRead, tags=["任务"])
async def pause(request: Request, run_id: UUID):
    try:
        row = await pause_run(request.app.state.sessions, run_id, owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    except RunCannotPause:
        raise HTTPException(409, "任务已经结束，不能暂停") from None
    return {**row, "run_id": row["id"]}


@router.post("/runs/{run_id}/resume", response_model=RunAccepted, status_code=202, tags=["任务"])
async def resume(request: Request, run_id: UUID):
    state = await resume_run(request.app.state.sessions, run_id, owner_id=request.state.owner_id,
                             limits=request.app.state.api_settings)
    if state == "missing":
        raise HTTPException(404, "任务不存在")
    if state == "active":
        raise HTTPException(409, "任务仍持有有效执行权，无需恢复")
    if state == "terminal":
        raise HTTPException(409, "任务已提交结果或已取消；重新处理请创建新任务")
    if state == "exhausted":
        raise HTTPException(409, "任务恢复次数已耗尽，请检查配置及错误记录后创建新任务")
    if state == "expired":
        raise HTTPException(409, "原 Agent 任务的执行时限或检查点保留期已过，请创建新任务")
    row = await require_run(request.app.state.sessions, run_id, owner_id=request.state.owner_id)
    return accepted(run_id, "queued", task_type=row["task_type"], resolved_mode=row["resolved_mode"])


@router.get("/traces/{tid}", tags=["任务"])
async def trace_details(request: Request, response: Response, tid: str, limit: Limit = 100, offset: Offset = 0):
    from src.tasks.diagnostics import trace_diagnostics
    response.headers["Cache-Control"] = "no-store"
    try:
        return await trace_diagnostics(request.app.state.sessions, tid, owner_id=request.state.owner_id, limit=limit, offset=offset)
    except RunNotFound:
        raise HTTPException(404, "Trace 不存在") from None
