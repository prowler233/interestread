"""HTTP 接口。通过 schemas 校验请求和响应，处理认证、任务操作和资讯查询。"""
import secrets
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.responses import HTMLResponse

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
    CredentialBody, CredentialRead, CredentialPurpose, ReportReviewBody,
    ErrorRead, FilterStatus, NewsRead, ObservationRead, Page, PipelineResult, RunAccepted,
    RunCreate, RunRead, RunStatus, AccountCredentials, SessionRead, UserPreferencesBody, UserRead, UserSettingsRead,
)
from src.schemas import (
    NamedSource, FeedBody, DeviceGrants, DeviceExchange,
    DevicePairStart, DevicePairCode,
)
from src.service import device_service, personal_source_service
from src.service import account_service, limit_service, admin_service, recovery_service
from src.schemas import Registration, RegistrationEmail, BindEmail, VerifyCode, RecoveryRequest, RecoverPassword, RegistrationSwitch, UserLimits
from src.schemas import PasswordChange
from src.service.evaluation_service import ReportPolicyUnavailable


bearer = HTTPBearer(auto_error=False)


# 账户接口独立校验用户会话，不接受共享 API 密钥作为用户身份。
account_router = APIRouter(prefix="/api", tags=["账户"])


def cookie_name(request):
    return "__Host-ir_session" if request.app.state.api_settings.public_mode else "ir_session"


def web_token(request):
    # 浏览器内嵌同源只读报告时不能设置自定义请求头，仍只接受本人会话。
    if (request.scope["endpoint"] is preview_report and "authorization" not in request.headers
            and request.headers.get("sec-fetch-site") == "same-origin"
            and request.headers.get("sec-fetch-dest") == "iframe"):
        return request.cookies.get(cookie_name(request), "")
    # 仅同源前端主动携带自定义头时接受 Cookie。显式授权头优先，禁止降级。
    if "authorization" not in request.headers and request.headers.get("x-interestread") == "web":
        return request.cookies.get(cookie_name(request), "")
    return ""


async def user_session(request, token):
    if token and token.startswith("local-test."):
        raise account_service.InvalidSession
    identity = await account_service.authenticate_session(request.app.state.sessions, token)
    # 用户即使耗尽额度或 Redis 离线，仍可撤销当前会话。
    if request.scope["endpoint"] is not logout_account:
        await limit_service.check_rate("user", identity.user.id, request.app.state.api_settings.requests_per_minute)
    return identity


@account_router.get("/auth/options")
async def auth_options(request: Request):
    options = {"registration_enabled": admin_service.registration_enabled(request.app.state.api_settings)}
    return options


@account_router.post("/auth/register-code", status_code=202)
async def register_code(request: Request, body: RegistrationEmail):
    if not admin_service.registration_enabled(request.app.state.api_settings):
        raise HTTPException(403, "当前未开放用户注册")
    await limit_service.check_rate("signup-ip", request.client.host if request.client else "unknown", 10, 3600)
    await limit_service.check_rate("signup-email", body.email.lower(), 4, 3600)
    try:
        await recovery_service.registration(body.email)
    except recovery_service.MailUnavailable:
        raise HTTPException(503, "验证码暂时无法发送") from None


async def current_session(request: Request, response: Response,
                          credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]):
    response.headers["Cache-Control"] = "no-store"
    try:
        return await user_session(request, credentials.credentials if credentials else web_token(request))
    except account_service.InvalidSession:
        raise HTTPException(401, "缺少、无效或已过期的用户会话",
                            headers={"WWW-Authenticate": "Bearer", "Cache-Control": "no-store"}) from None


CurrentSession = Annotated[account_service.SessionIdentity, Depends(current_session)]


@account_router.post("/auth/register", response_model=UserRead, status_code=201)
async def register_account(request: Request, response: Response, body: Registration):
    response.headers["Cache-Control"] = "no-store"
    if not admin_service.registration_enabled(request.app.state.api_settings):
        raise HTTPException(403, "当前未开放用户注册")
    await limit_service.check_rate("register", request.client.host if request.client else "unknown",
                                   request.app.state.api_settings.registrations_per_hour, 3600)
    try:
        await recovery_service.registration(body.email, body.code.get_secret_value())
        return await account_service.register_user(request.app.state.sessions, body)
    except account_service.InvalidSession:
        raise HTTPException(400, "邮箱验证码无效或已过期") from None
    except recovery_service.MailUnavailable:
        raise HTTPException(503, "暂时无法验证邮箱") from None
    except account_service.UsernameTaken:
        raise HTTPException(409, "用户名已被使用") from None


@account_router.post("/auth/forgot-password", status_code=202)
async def forgot_password(request: Request, body: RecoveryRequest, background: BackgroundTasks):
    await limit_service.check_rate("recovery-ip", request.client.host if request.client else "unknown", 10, 3600)
    await limit_service.check_rate("recovery-user", body.username.lower(), 4, 3600)
    background.add_task(recovery_service.issue, request.app.state.sessions, body.username)
    return {"detail": "若账户已绑定恢复邮箱，将收到一封验证码邮件。"}


@account_router.post("/auth/reset-password", status_code=204)
async def recover_account(request: Request, body: RecoverPassword):
    await limit_service.check_rate("reset-ip", request.client.host if request.client else "unknown", 10)
    await limit_service.check_rate("reset-user", body.username.lower(), 10, 600)
    try:
        await recovery_service.redeem(request.app.state.sessions, body)
    except account_service.InvalidSession:
        raise HTTPException(400, "验证码无效或已过期") from None
    return Response(status_code=204, headers={"Cache-Control": "no-store"})


@account_router.post("/me/recovery-email", status_code=202)
async def bind_recovery_email(request: Request, body: BindEmail, identity: CurrentSession):
    await limit_service.check_rate("bind-user", identity.user.id, 5, 3600)
    await limit_service.check_rate("bind-email", body.email.lower(), 5, 3600)
    try:
        await recovery_service.issue(request.app.state.sessions, identity.user.username, binding=body, identity=identity)
    except account_service.InvalidSession:
        raise HTTPException(403, "当前密码不正确或会话已失效") from None
    except recovery_service.MailUnavailable:
        raise HTTPException(503, "邮件发送失败，请联系管理员检查邮件配置") from None
    return {"detail": "请查收邮箱验证码"}


@account_router.post("/me/recovery-email/verify", status_code=204)
async def verify_recovery_email(request: Request, body: VerifyCode, identity: CurrentSession):
    await limit_service.check_rate("bind-verify", identity.user.id, 10, 600)
    try:
        await recovery_service.redeem(request.app.state.sessions, body, identity=identity)
    except account_service.InvalidSession:
        raise HTTPException(400, "验证码无效或已过期") from None
    return Response(status_code=204)


@account_router.get("/me/security")
async def security(identity: CurrentSession):
    return {"is_admin": identity.is_admin, "recovery_email": identity.recovery_email}


async def administrator(identity: CurrentSession):
    if not identity.is_admin:
        raise HTTPException(403, "需要管理员权限")
    return identity.user.username


Administrator = Annotated[str, Depends(administrator)]


@account_router.get("/admin/overview")
async def admin_overview(request: Request, actor: Administrator, limit: int = Query(20, ge=1, le=100),
                         offset: int = Query(0, ge=0), q: str = Query("", max_length=64)):
    return await admin_service.overview(request.app.state.sessions, request.app.state.api_settings,
                                        limit, offset, q.strip())


@account_router.put("/admin/registration")
async def registration_policy(request: Request, body: RegistrationSwitch, actor: Administrator):
    try:
        await admin_service.set_registration(request.app.state.sessions, actor,
                                             request.app.state.api_settings, body.enabled)
    except ValueError:
        raise HTTPException(403, "服务器未允许开放注册") from None
    except OSError:
        raise HTTPException(503, "无法更新服务器注册设置") from None
    return {"registration_enabled": body.enabled}


@account_router.post("/admin/users/{user_id}/{action}", status_code=204)
async def control_user(request: Request, user_id: UUID, action: Literal["disable","enable","logout","quota","recovery"],
                       actor: Administrator, background: BackgroundTasks, body: UserLimits | None = None):
    if (action == "quota") != (body is not None):
        raise HTTPException(422, "仅额度更新需要提交额度参数")
    try:
        username = await admin_service.manage_user(request.app.state.sessions, actor, user_id, action, body)
        if action == "recovery":
            background.add_task(recovery_service.issue, request.app.state.sessions, username)
    except admin_service.UnverifiedAccount:
        raise HTTPException(409, "账户已停用或没有验证过恢复邮箱") from None
    except LookupError:
        raise HTTPException(404, "账户不存在") from None
    except admin_service.ProtectedAccount:
        raise HTTPException(403, "管理账户请通过服务器终端维护") from None
    return Response(status_code=204)


@account_router.post("/auth/login", response_model=SessionRead)
async def login_account(request: Request, response: Response, body: AccountCredentials):
    response.headers["Cache-Control"] = "no-store"
    await limit_service.check_rate("login", request.client.host if request.client else "unknown",
                                   request.app.state.api_settings.login_per_minute)
    try:
        return await account_service.login(request.app.state.sessions, body,
                                          request.app.state.api_settings.session_ttl_seconds)
    except account_service.InvalidSession:
        raise HTTPException(401, "用户名或密码错误，或账户不可用",
                            headers={"WWW-Authenticate": "Bearer", "Cache-Control": "no-store"}) from None


@account_router.post("/auth/web-login")
async def web_login(request: Request, response: Response, body: AccountCredentials):
    if request.headers.get("x-interestread") != "web":
        raise HTTPException(403, "请使用本站登录页")
    result = await login_account(request, response, body)
    settings = request.app.state.api_settings
    response.set_cookie(cookie_name(request), result["access_token"], httponly=True, samesite="strict",
                        secure=settings.public_mode or request.url.scheme == "https",
                        max_age=settings.session_ttl_seconds)
    return {"expires_at": result["expires_at"]}


def signed_out(request):
    response = Response(status_code=204, headers={"Cache-Control": "no-store"})
    response.delete_cookie(cookie_name(request), secure=request.app.state.api_settings.public_mode,
                           httponly=True, samesite="strict")
    return response


@account_router.post("/auth/logout", status_code=204)
async def logout_account(request: Request, identity: CurrentSession):
    await account_service.logout(request.app.state.sessions, identity)
    return signed_out(request)


@account_router.put("/me/password", status_code=204)
async def update_password(request: Request, body: PasswordChange, identity: CurrentSession):
    await limit_service.check_rate("password", identity.user.id, request.app.state.api_settings.login_per_minute)
    try:
        await account_service.change_password(request.app.state.sessions, identity, body)
    except account_service.InvalidSession:
        raise HTTPException(403, "当前密码不正确或会话已失效") from None
    return signed_out(request)


@account_router.get("/me/usage")
async def usage(request: Request, identity: CurrentSession):
    return await limit_service.user_usage(request.app.state.sessions, identity.user.id, request.app.state.api_settings)


@account_router.get("/me", response_model=UserRead)
async def get_current_account(identity: CurrentSession, response: Response):
    response.headers["X-Session-Expires-At"] = identity.expires_at.isoformat()
    return identity.user


@account_router.post("/me/feeds", status_code=201)
async def add_feed(request: Request, body: FeedBody, identity: CurrentSession):
    await limit_service.check_rate("feed-validate", identity.user.id, 20)
    try:
        return await personal_source_service.add_feed(request.app.state.sessions, identity.user.id, body)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None


@account_router.delete("/me/feeds/{uid}", status_code=204)
async def remove_feed(request: Request, uid: UUID, identity: CurrentSession):
    if not await personal_source_service.remove(request.app.state.sessions, identity.user.id, uid):
        raise HTTPException(404, "Feed 不存在")


@account_router.post("/me/devices", status_code=201)
async def bind_device(request: Request, response: Response, body: NamedSource, identity: CurrentSession):
    response.headers["Cache-Control"] = "no-store"
    try:
        return await device_service.bind(request.app.state.sessions, identity.user.id, body.name)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None


@account_router.put("/me/devices/{uid}", status_code=204)
async def grant_device(request: Request, uid: UUID, body: DeviceGrants, identity: CurrentSession):
    try:
        await device_service.authorize(request.app.state.sessions, identity.user.id, uid, body.authorized)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None


@account_router.delete("/me/devices/{uid}", status_code=204)
async def remove_device(request: Request, uid: UUID, identity: CurrentSession):
    if not await personal_source_service.remove(request.app.state.sessions, identity.user.id, uid, device=True):
        raise HTTPException(404, "设备不存在")


@account_router.post("/device/pair/start", status_code=201)
async def device_pair_start(request: Request, body: DevicePairStart):
    await limit_service.check_rate(
        "device-pair-start", request.client.host if request.client else "unknown", 60, 600)
    return await device_service.pair_start(
        request.app.state.sessions, body.client_id, body.name)


@account_router.post("/device/pair/approve")
async def device_pair_approve(request: Request, body: DevicePairCode, identity: CurrentSession):
    try:
        return await device_service.pair_approve(
            request.app.state.sessions, identity.user.id, body.request_id, body.secret)
    except device_service.PairingError as exc:
        raise HTTPException(400, str(exc)) from None


@account_router.post("/device/pair/claim")
async def device_pair_claim(request: Request, body: DevicePairCode):
    await limit_service.check_rate(
        "device-pair-claim", request.client.host if request.client else "unknown", 900, 600)
    try:
        return await device_service.pair_claim(
            request.app.state.sessions, body.request_id, body.secret)
    except device_service.PairingPending:
        raise HTTPException(425, "等待浏览器确认") from None
    except device_service.PairingError as exc:
        raise HTTPException(400, str(exc)) from None


@account_router.post("/device/exchange")
async def exchange(request: Request, body: DeviceExchange,
                   auth: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]):
    if auth:
        try:
            return await device_service.exchange(request.app.state.sessions, auth.credentials, body)
        except PermissionError:
            pass
    raise HTTPException(401, "设备凭证无效")


@account_router.get("/me/preferences", response_model=UserPreferencesBody)
async def read_preferences(request: Request, identity: CurrentSession):
    return await account_service.get_preferences(request.app.state.sessions, identity.user.id)


@account_router.put("/me/preferences", response_model=UserPreferencesBody)
async def replace_preferences(request: Request, body: UserPreferencesBody, identity: CurrentSession):
    try:
        return await account_service.save_preferences(request.app.state.sessions, identity.user.id, body)
    except account_service.InvalidSourceSelection:
        raise HTTPException(422, "所选设备能力不可用，请检查平台登录与授权") from None


@account_router.get("/me/settings", response_model=UserSettingsRead)
async def read_settings(request: Request, identity: CurrentSession):
    from src.service.settings_service import get_user_settings, SettingsUnavailable
    try:
        return await get_user_settings(request.app.state.sessions, identity.user.id)
    except SettingsUnavailable:
        raise HTTPException(503, "服务器设置暂不可读取，请联系部署者检查配置") from None


@account_router.get("/me/credentials", response_model=list[CredentialRead])
async def read_credentials(request: Request, identity: CurrentSession):
    from src.service.credential_service import list_credentials
    return await list_credentials(request.app.state.sessions, identity.user.id)


@account_router.put("/me/credentials/{purpose}/{provider}", response_model=CredentialRead)
async def put_credential(request: Request, purpose: CredentialPurpose,
                         provider: str, body: CredentialBody,
                         identity: CurrentSession):
    from src.service.credential_service import save_credential, CredentialUnavailable
    try:
        return await save_credential(request.app.state.sessions, identity.user.id, purpose, provider, body)
    except CredentialUnavailable as exc:
        raise HTTPException(503, str(exc)) from None
    except (ValueError, OSError):
        raise HTTPException(422, "服务商未启用或服务器模型目录不可用") from None


@account_router.delete("/me/credentials/{purpose}/{provider}", status_code=204)
async def remove_credential(request: Request, purpose: CredentialPurpose,
                            provider: str, identity: CurrentSession):
    from src.service.credential_service import delete_credential
    await delete_credential(request.app.state.sessions, identity.user.id, purpose, provider)
    return Response(status_code=204, headers={"Cache-Control": "no-store"})


@account_router.get("/llm/models")
async def read_model_catalog(identity: CurrentSession):
    from src.service.llm_service import model_catalog
    try:
        return model_catalog()
    except (ValueError, OSError):
        raise HTTPException(503, "服务器模型目录不可用") from None


async def authenticate(request: Request, response: Response,
                       credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]):
    settings = request.app.state.api_settings
    response.headers["Cache-Control"] = "no-store"
    request.state.owner_id = None
    token = credentials.credentials if credentials else web_token(request)
    if token:
        if credentials and settings.auth_enabled and not settings.public_mode and secrets.compare_digest(
                credentials.credentials.encode(), settings.key.get_secret_value().encode()):
            return
        try:
            identity = await user_session(request, token)
        except account_service.InvalidSession:
            raise HTTPException(401, "缺少或无效的访问凭据", headers={"WWW-Authenticate": "Bearer"}) from None
        request.state.owner_id = identity.user.id
    elif settings.auth_enabled or settings.public_mode or "authorization" in request.headers or "x-interestread" in request.headers:
        raise HTTPException(401, "缺少访问凭据", headers={"WWW-Authenticate": "Bearer"})

router = APIRouter(prefix="/api", dependencies=[Depends(authenticate)])
Limit = Annotated[int, Query(ge=1, le=100)]
Offset = Annotated[int, Query(ge=0)]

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

@router.get("/workflow/progress", tags=["任务"])
async def stream_workflow_progress(request: Request):
    """短周期重连以重新校验会话，每次推送完整快照，断线后无需回放。"""
    import asyncio
    import json
    from fastapi.responses import StreamingResponse
    from src.service.run_service import workflow_progress

    async def events():
        previous = None
        for tick in range(30):
            if await request.is_disconnected():
                return
            data = await workflow_progress(request.app.state.sessions, request.state.owner_id)
            if data != previous:
                yield "data: " + json.dumps(data) + "\n\n"
                previous = data
            elif tick % 10 == 0:
                yield ": keepalive\n\n"
            await asyncio.sleep(1 if data["active"] else 2)

    return StreamingResponse(events(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@router.get("/runs/{run_id}", response_model=RunRead, tags=["任务"])
async def run_status(request: Request, run_id: UUID):
    return await get_run(request, run_id)

@router.get("/runs/{run_id}/result", response_model=PipelineResult | AnalysisResult, tags=["任务"])
async def run_result(request: Request, run_id: UUID):
    try:
        return await get_completed_result(request.app.state.sessions, run_id, owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    except RunResultUnavailable as error:
        raise HTTPException(409, str(error), headers={"Retry-After": "2"}) from None

@router.get("/runs/{run_id}/report", response_class=HTMLResponse, tags=["分析"])
async def run_report(request: Request, run_id: UUID, download: bool = False):
    return await report_response(request, run_id, request.state.owner_id, download=download)


@account_router.get("/runs/{run_id}/report/preview", response_class=HTMLResponse)
async def preview_report(request: Request, run_id: UUID, identity: CurrentSession):
    return await report_response(request, run_id, identity.user.id, preview=True)


async def report_response(request, run_id, owner_id, *, download=False, preview=False):
    from src.service.report_service import get_analysis_report, report_csp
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
    from src.service.evaluation_service import report_evaluation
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


@router.get("/runs/{run_id}/diagnostics", tags=["任务"])
async def diagnostics(request: Request, response: Response, run_id: UUID, limit: Limit = 20, offset: Offset = 0):
    """按时间倒序查看异常，包括重试后已经恢复的记录。"""
    from src.service.diagnostics_service import run_diagnostics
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

@router.get("/runs/{run_id}/analysis/progress", tags=["分析"])
async def investigation_progress(request: Request, run_id: UUID, limit: Limit = 10, offset: Offset = 0):
    from src.service.analysis_service import analysis_progress
    try:
        return await analysis_progress(request.app.state.sessions, run_id, owner_id=request.state.owner_id,
                                       limit=limit, offset=offset)
    except RunNotFound:
        raise HTTPException(404, "调查任务不存在") from None


@router.get("/runs/{run_id}/analysis/trace", tags=["分析"])
async def analysis_trace(request: Request, run_id: UUID,
                         kind: Literal["messages", "model_calls", "tool_calls"] = "messages",
                         limit: Limit = 20, offset: Offset = 0):
    from src.service.analysis_service import analysis_trace as load_trace
    try:
        return await load_trace(request.app.state.sessions, run_id, kind, limit=limit, offset=offset,
                                 owner_id=request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None

@router.get("/news", response_model=Page[NewsRead], tags=["资讯"])
async def list_news(request: Request, category: str | None = None, status: FilterStatus | None = "kept", source_id: str | None = None,
                    bucket: Literal["all", "active", "archived", "expired"] = "all",
                    q: Annotated[str | None, Query(min_length=1, max_length=200)] = None,
                    limit: Limit = 20, offset: Offset = 0):
    return await list_news_records(request.app.state.sessions, category=category, status=status, source_id=source_id, bucket=bucket,
                                   q=q, limit=limit, offset=offset, owner_id=request.state.owner_id)

@router.get("/news/{news_item_id}", response_model=NewsRead, tags=["资讯"])
async def news_detail(request: Request, news_item_id: UUID):
    try:
        return await require_news_item(request.app.state.sessions, news_item_id, owner_id=request.state.owner_id)
    except NewsNotFound:
        raise HTTPException(404, "资讯不存在") from None

@router.get("/news/{news_item_id}/observations", response_model=Page[ObservationRead], tags=["资讯"])
async def history(request: Request, news_item_id: UUID, source_id: str | None = None,
                  limit: Limit = 20, offset: Offset = 0):
    try:
        return await get_news_history(request.app.state.sessions, news_item_id, source_id=source_id,
                                      limit=limit, offset=offset, owner_id=request.state.owner_id)
    except NewsNotFound:
        raise HTTPException(404, "资讯不存在") from None

# 事件路由复用现有路由器的认证依赖。
from src.schemas import TrackInvestigation, EventRefresh
from src.service import event_service


@router.post("/events", status_code=201, tags=["事件"])
async def create_event(request: Request, response: Response, body: TrackInvestigation):
    try:
        event_id = await event_service.track(request.app.state.sessions,body.investigation_id,request.state.owner_id)
    except RunNotFound:
        raise HTTPException(404,"调查不存在") from None
    except event_service.EventConflict as exc:
        raise HTTPException(409,str(exc)) from None
    response.headers["Location"] = f"/api/events/{event_id}"
    return {"event_id":event_id}


@router.get("/events", tags=["事件"])
async def events_list(request: Request, limit: Limit = 20, offset: Offset = 0):
    return await event_service.list_events(request.app.state.sessions, limit, offset, owner_id=request.state.owner_id)


@router.get("/events/{event_id}", tags=["事件"])
async def event_detail(request: Request, event_id: UUID):
    try:
        return await event_service.event_detail(request.app.state.sessions, event_id, owner_id=request.state.owner_id)
    except event_service.EventNotFound:
        raise HTTPException(404, "事件不存在") from None


@router.post("/events/{event_id}/refresh", status_code=202, tags=["事件"])
async def refresh_event(request: Request, event_id: UUID, body: EventRefresh = EventRefresh()):
    try:
        run_id = await event_service.investigate_more(request.app.state.sessions, event_id, body.run_id,
            owner_id=request.state.owner_id, limits=request.app.state.api_settings)
    except event_service.EventNotFound:
        raise HTTPException(404, "事件不存在") from None
    except RunNotFound:
        raise HTTPException(404, "任务不存在") from None
    except event_service.EventConflict as exc:
        raise HTTPException(409, str(exc)) from None
    return {**accepted(run_id, "queued",task_type="agent",resolved_mode="agent").model_dump(), "result_url": f"/api/events/{event_id}"}
