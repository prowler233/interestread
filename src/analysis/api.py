"""所属业务的 HTTP 接口。"""
from typing import Literal
from uuid import UUID
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from src.contracts.errors import AppError, ErrorCode
from src.api.auth import Limit, Offset, authenticate
from src.contracts.schemas import (
    FollowupCreate, RunAccepted,
)
from src.tasks.runs import (
    RunNotFound, require_run,
)
from src.tasks.api import accepted


router = APIRouter(dependencies=[Depends(authenticate)])


@router.get("/runs/{run_id}/analysis/progress", tags=["分析"])
async def investigation_progress(request: Request, run_id: UUID, limit: Limit = 10, offset: Offset = 0):
    from src.analysis.service import analysis_progress
    try:
        return await analysis_progress(request.app.state.sessions, run_id, owner_id=request.state.owner_id,
                                       limit=limit, offset=offset)
    except RunNotFound:
        raise HTTPException(404, "调查任务不存在") from None



@router.post("/runs/{run_id}/analysis/questions", response_model=RunAccepted, status_code=202, tags=["分析"])
async def followup_question(request: Request, response: Response, run_id: UUID, body: FollowupCreate):
    from redis.exceptions import RedisError
    from src.analysis.checkpoint import CheckpointUnavailable
    from src.analysis.conversation import FollowupConflict, ask_followup
    try:
        child_id = await ask_followup(request.app.state.sessions, run_id, body,
            owner_id=request.state.owner_id, limits=request.app.state.api_settings)
        row = await require_run(request.app.state.sessions, child_id, owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "调查任务不存在") from None
    except FollowupConflict as exc:
        raise HTTPException(409, str(exc)) from None
    except (CheckpointUnavailable, RedisError, OSError, TimeoutError):
        raise AppError(ErrorCode.STORAGE, status_code=503) from None
    response.headers["Location"] = f"/api/runs/{child_id}"
    return accepted(child_id, row["status"], task_type="agent", resolved_mode="agent")



@router.get("/runs/{run_id}/analysis/trace", tags=["分析"])
async def analysis_trace(request: Request, run_id: UUID,
                         kind: Literal["messages", "model_calls", "tool_calls"] = "messages",
                         limit: Limit = 20, offset: Offset = 0):
    from src.analysis.service import analysis_trace as load_trace
    try:
        return await load_trace(request.app.state.sessions, run_id, kind, limit=limit, offset=offset,
                                 owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None



@router.get("/runs/{run_id}/analysis/dialogue", tags=["分析"])
async def dialogue(request: Request, run_id: UUID, limit: Limit = 20, offset: Offset = 0):
    from src.analysis.service import analysis_dialogue
    try:
        return await analysis_dialogue(request.app.state.sessions, run_id,
            owner_id=request.state.owner_id, limit=limit, offset=offset)
    except RunNotFound:
        raise HTTPException(404, "调查任务不存在") from None

