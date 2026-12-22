"""账户、管理员及个人设置接口。"""
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request, Response

from src.api.auth import CurrentSession, cookie_name
from src.contracts.schemas import (
    AccountCredentials, BindEmail, CredentialBody, CredentialPurpose, CredentialRead,
    PasswordChange, RecoverPassword, RecoveryRequest, Registration, RegistrationEmail,
    RegistrationSwitch, SessionRead, UserLimits, UserPreferencesBody, UserRead,
    UserSettingsRead, VerifyCode,
)
from src.accounts import auth as account_service
from src.accounts import admin as admin_service
from src.tasks import limits as limit_service
from src.accounts import recovery as recovery_service


router = APIRouter(tags=["账户"])

@router.get("/auth/options")
async def auth_options(request: Request):
    options = {"registration_enabled": admin_service.registration_enabled(request.app.state.api_settings)}
    return options


@router.post("/auth/register-code", status_code=202)
async def register_code(request: Request, body: RegistrationEmail):
    if not admin_service.registration_enabled(request.app.state.api_settings):
        raise HTTPException(403, "当前未开放用户注册")
    await limit_service.check_rate("signup-ip", request.client.host if request.client else "unknown", 10, 3600)
    await limit_service.check_rate("signup-email", body.email.lower(), 4, 3600)
    try:
        await recovery_service.registration(body.email)
    except recovery_service.MailUnavailable:
        raise HTTPException(503, "验证码暂时无法发送") from None


@router.post("/auth/register", response_model=UserRead, status_code=201)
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


@router.post("/auth/forgot-password", status_code=202)
async def forgot_password(request: Request, body: RecoveryRequest, background: BackgroundTasks):
    await limit_service.check_rate("recovery-ip", request.client.host if request.client else "unknown", 10, 3600)
    await limit_service.check_rate("recovery-user", body.username.lower(), 4, 3600)
    background.add_task(recovery_service.issue, request.app.state.sessions, body.username)
    return {"detail": "若账户已绑定恢复邮箱，将收到一封验证码邮件。"}


@router.post("/auth/reset-password", status_code=204)
async def recover_account(request: Request, body: RecoverPassword):
    await limit_service.check_rate("reset-ip", request.client.host if request.client else "unknown", 10)
    await limit_service.check_rate("reset-user", body.username.lower(), 10, 600)
    try:
        await recovery_service.redeem(request.app.state.sessions, body)
    except account_service.InvalidSession:
        raise HTTPException(400, "验证码无效或已过期") from None
    return Response(status_code=204, headers={"Cache-Control": "no-store"})


@router.post("/me/recovery-email", status_code=202)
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


@router.post("/me/recovery-email/verify", status_code=204)
async def verify_recovery_email(request: Request, body: VerifyCode, identity: CurrentSession):
    await limit_service.check_rate("bind-verify", identity.user.id, 10, 600)
    try:
        await recovery_service.redeem(request.app.state.sessions, body, identity=identity)
    except account_service.InvalidSession:
        raise HTTPException(400, "验证码无效或已过期") from None
    return Response(status_code=204)


@router.get("/me/security")
async def security(identity: CurrentSession):
    return {"is_admin": identity.is_admin, "recovery_email": identity.recovery_email}


async def administrator(identity: CurrentSession):
    if not identity.is_admin:
        raise HTTPException(403, "需要管理员权限")
    return identity.user.username


Administrator = Annotated[str, Depends(administrator)]


@router.get("/admin/overview")
async def admin_overview(request: Request, actor: Administrator, limit: int = Query(20, ge=1, le=100),
                         offset: int = Query(0, ge=0), q: str = Query("", max_length=64)):
    return await admin_service.overview(request.app.state.sessions, request.app.state.api_settings,
                                        limit, offset, q.strip())


@router.put("/admin/registration")
async def registration_policy(request: Request, body: RegistrationSwitch, actor: Administrator):
    try:
        await admin_service.set_registration(request.app.state.sessions, actor,
                                             request.app.state.api_settings, body.enabled)
    except ValueError:
        raise HTTPException(403, "服务器未允许开放注册") from None
    except OSError:
        raise HTTPException(503, "无法更新服务器注册设置") from None
    return {"registration_enabled": body.enabled}


@router.post("/admin/users/{user_id}/{action}", status_code=204)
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


@router.post("/auth/login", response_model=SessionRead)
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


@router.post("/auth/web-login")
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


@router.post("/auth/logout", status_code=204)
async def logout_account(request: Request, identity: CurrentSession):
    await account_service.logout(request.app.state.sessions, identity)
    return signed_out(request)


@router.put("/me/password", status_code=204)
async def update_password(request: Request, body: PasswordChange, identity: CurrentSession):
    await limit_service.check_rate("password", identity.user.id, request.app.state.api_settings.login_per_minute)
    try:
        await account_service.change_password(request.app.state.sessions, identity, body)
    except account_service.InvalidSession:
        raise HTTPException(403, "当前密码不正确或会话已失效") from None
    return signed_out(request)


@router.get("/me/usage")
async def usage(request: Request, identity: CurrentSession):
    return await limit_service.user_usage(request.app.state.sessions, identity.user.id, request.app.state.api_settings)


@router.get("/me", response_model=UserRead)
async def get_current_account(identity: CurrentSession, response: Response):
    response.headers["X-Session-Expires-At"] = identity.expires_at.isoformat()
    return identity.user


@router.get("/me/preferences", response_model=UserPreferencesBody)
async def read_preferences(request: Request, identity: CurrentSession):
    return await account_service.get_preferences(request.app.state.sessions, identity.user.id)


@router.put("/me/preferences", response_model=UserPreferencesBody)
async def replace_preferences(request: Request, body: UserPreferencesBody, identity: CurrentSession):
    try:
        return await account_service.save_preferences(request.app.state.sessions, identity.user.id, body)
    except account_service.InvalidSourceSelection:
        raise HTTPException(422, "所选设备能力不可用，请检查平台登录与授权") from None


@router.get("/me/settings", response_model=UserSettingsRead)
async def read_settings(request: Request, identity: CurrentSession):
    from src.accounts.preferences import get_user_settings, SettingsUnavailable
    try:
        return await get_user_settings(request.app.state.sessions, identity.user.id)
    except SettingsUnavailable:
        raise HTTPException(503, "服务器设置暂不可读取，请联系部署者检查配置") from None


@router.get("/me/credentials", response_model=list[CredentialRead])
async def read_credentials(request: Request, identity: CurrentSession):
    from src.accounts.credentials import list_credentials
    return await list_credentials(request.app.state.sessions, identity.user.id)


@router.put("/me/credentials/{purpose}/{provider}", response_model=CredentialRead)
async def put_credential(request: Request, purpose: CredentialPurpose,
                         provider: str, body: CredentialBody,
                         identity: CurrentSession):
    from src.accounts.credentials import save_credential, CredentialUnavailable
    try:
        return await save_credential(request.app.state.sessions, identity.user.id, purpose, provider, body)
    except CredentialUnavailable as exc:
        raise HTTPException(503, str(exc)) from None
    except (ValueError, OSError):
        raise HTTPException(422, "服务商未启用或服务器模型目录不可用") from None


@router.delete("/me/credentials/{purpose}/{provider}", status_code=204)
async def remove_credential(request: Request, purpose: CredentialPurpose,
                            provider: str, identity: CurrentSession):
    from src.accounts.credentials import delete_credential
    await delete_credential(request.app.state.sessions, identity.user.id, purpose, provider)
    return Response(status_code=204, headers={"Cache-Control": "no-store"})


@router.get("/llm/models")
async def read_model_catalog(identity: CurrentSession):
    from src.analysis.providers import model_catalog
    try:
        return model_catalog()
    except (ValueError, OSError):
        raise HTTPException(503, "服务器模型目录不可用") from None
