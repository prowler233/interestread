"""个人 Feed 的添加验证与删除接口。"""
from uuid import UUID

from fastapi import APIRouter, HTTPException, Request

from src.api.auth import CurrentSession
from src.contracts.schemas import FeedBody
from src.tasks import limits as limit_service
from src.sources import feeds as personal_source_service


router = APIRouter(tags=["账户"])


@router.post("/me/feeds", status_code=201)
async def add_feed(request: Request, body: FeedBody, identity: CurrentSession):
    await limit_service.check_rate("feed-validate", identity.user.id, 20)
    try:
        return await personal_source_service.add_feed(request.app.state.sessions, identity.user.id, body)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None


@router.delete("/me/feeds/{uid}", status_code=204)
async def remove_feed(request: Request, uid: UUID, identity: CurrentSession):
    if not await personal_source_service.remove(request.app.state.sessions, identity.user.id, uid):
        raise HTTPException(404, "Feed 不存在")


