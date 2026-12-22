"""所属业务的 HTTP 接口。"""
from typing import Annotated
from uuid import UUID
from src.telemetry.transport import TraceUnavailable
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.security import HTTPAuthorizationCredentials
from src.api.auth import CurrentSession, bearer
from src.contracts.schemas import DeviceExchange, DeviceGrants, DevicePairCode, DevicePairStart, NamedSource
from src.devices import service as device_service
from src.tasks import limits as limit_service
from src.sources import feeds as personal_source_service


router = APIRouter(tags=["设备"])


@router.post("/me/devices", status_code=201)
async def bind_device(request: Request, response: Response, body: NamedSource, identity: CurrentSession):
    response.headers["Cache-Control"] = "no-store"
    try:
        return await device_service.bind(request.app.state.sessions, identity.user.id, body.name)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None



@router.put("/me/devices/{uid}", status_code=204)
async def grant_device(request: Request, uid: UUID, body: DeviceGrants, identity: CurrentSession):
    try:
        await device_service.authorize(request.app.state.sessions, identity.user.id, uid, body.authorized)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None



@router.delete("/me/devices/{uid}", status_code=204)
async def remove_device(request: Request, uid: UUID, identity: CurrentSession):
    if not await personal_source_service.remove(request.app.state.sessions, identity.user.id, uid, device=True):
        raise HTTPException(404, "设备不存在")



@router.post("/device/pair/start", status_code=201)
async def device_pair_start(request: Request, body: DevicePairStart):
    await limit_service.check_rate(
        "device-pair-start", request.client.host if request.client else "unknown", 60, 600)
    loopback = bool(request.client and request.client.host in ("127.0.0.1", "::1"))
    auto_approve = bool(
        body.local and loopback and not request.app.state.api_settings.public_mode)
    return await device_service.pair_start(
        request.app.state.sessions, body.client_id, body.name, auto_approve=auto_approve)



@router.post("/device/pair/approve")
async def device_pair_approve(request: Request, body: DevicePairCode, identity: CurrentSession):
    try:
        return await device_service.pair_approve(
            request.app.state.sessions, identity.user.id, body.request_id, body.secret)
    except device_service.PairingError as exc:
        raise HTTPException(400, str(exc)) from None



@router.post("/device/pair/claim")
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



@router.post("/device/exchange")
async def exchange(request: Request, body: DeviceExchange,
                   auth: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]):
    if auth:
        try:
            return await device_service.exchange(request.app.state.sessions, auth.credentials, body)
        except TraceUnavailable:
            raise HTTPException(503, "诊断待补报，请稍后重试") from None
        except ValueError:
            raise HTTPException(400, "设备诊断批次无效") from None
        except PermissionError:
            pass
    raise HTTPException(401, "设备凭证无效")

