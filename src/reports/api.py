"""所属业务的 HTTP 接口。"""
from uuid import UUID
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import HTMLResponse
from src.api.auth import CurrentSession, authenticate
from src.contracts.schemas import (
    ReportReviewBody,
)
from src.reports.evaluation import ReportPolicyUnavailable
from src.tasks.runs import (
    RunNotFound, RunResultUnavailable,
)


router = APIRouter(dependencies=[Depends(authenticate)])
preview_router = APIRouter(tags=["报告"])


@router.get("/runs/{run_id}/report", response_class=HTMLResponse, tags=["分析"])
async def run_report(request: Request, run_id: UUID, download: bool = False):
    return await report_response(request, run_id, request.state.owner_id, download=download)



@preview_router.get("/runs/{run_id}/report/preview", response_class=HTMLResponse)
async def preview_report(request: Request, run_id: UUID, identity: CurrentSession):
    return await report_response(request, run_id, identity.user.id, preview=True)



async def report_response(request, run_id, owner_id, *, download=False, preview=False):
    from src.reports.render import get_analysis_report, report_csp
    try:
        content = await get_analysis_report(request.app.state.sessions, run_id, owner_id=owner_id)
    except ReportPolicyUnavailable as error:
        raise HTTPException(503, str(error)) from None
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    except RunResultUnavailable as error:
        raise HTTPException(409, str(error)) from None
    headers = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff",
               "Referrer-Policy": "no-referrer", "Content-Security-Policy": report_csp(preview=preview)}
    if download:
        headers["Content-Disposition"] = f'attachment; filename="interestread-{run_id}.html"'
    return HTMLResponse(content, headers=headers)



async def _evaluation(request, response, run_id, body=None):
    from src.reports.evaluation import report_evaluation
    response.headers["Cache-Control"] = "no-store"
    try:
        return await report_evaluation(request.app.state.sessions, run_id,
                                       owner_id=request.state.owner_id, body=body)
    except ReportPolicyUnavailable as error:
        raise HTTPException(503, str(error)) from None
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    except RunResultUnavailable as error:
        raise HTTPException(409, str(error)) from None



@router.get("/runs/{run_id}/evaluation", tags=["分析"])
async def evaluation(request: Request, response: Response, run_id: UUID):
    """返回引用覆盖、复核标准及当前报告版本的个人判定。"""
    return await _evaluation(request, response, run_id)



@router.put("/runs/{run_id}/evaluation", tags=["分析"])
async def review_report(request: Request, response: Response, run_id: UUID, body: ReportReviewBody):
    """按最终发现顺序提交完整复核，覆盖本人对同版报告的旧判定。"""
    if request.state.owner_id is None:
        raise HTTPException(403, "仅个人账户可提交复核")
    return await _evaluation(request, response, run_id, body)

