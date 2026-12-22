"""账户会话和业务 API 认证。"""
import secrets
from typing import Annotated

from fastapi import Depends, HTTPException, Query, Request, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from src.accounts import auth as account_service
from src.tasks import limits as limit_service


bearer = HTTPBearer(auto_error=False)

def cookie_name(request):
    return "__Host-ir_session" if request.app.state.api_settings.public_mode else "ir_session"


def web_token(request):
    from src.reports.api import preview_report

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
    from src.accounts.api import logout_account

    if token and token.startswith("local-test."):
        raise account_service.InvalidSession
    identity = await account_service.authenticate_session(request.app.state.sessions, token)
    # 用户即使耗尽额度或 Redis 离线，仍可撤销当前会话。
    if request.scope["endpoint"] is not logout_account:
        await limit_service.check_rate("user", identity.user.id, request.app.state.api_settings.requests_per_minute)
    return identity


async def current_session(request: Request, response: Response,
                          credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]):
    response.headers["Cache-Control"] = "no-store"
    try:
        return await user_session(request, credentials.credentials if credentials else web_token(request))
    except account_service.InvalidSession:
        raise HTTPException(401, "缺少、无效或已过期的用户会话",
                            headers={"WWW-Authenticate": "Bearer", "Cache-Control": "no-store"}) from None


CurrentSession = Annotated[account_service.SessionIdentity, Depends(current_session)]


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


Limit = Annotated[int, Query(ge=1, le=100)]
Offset = Annotated[int, Query(ge=0)]
