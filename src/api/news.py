"""资讯库及历史事件接口。"""
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from src.api.auth import Limit, Offset, authenticate
from src.schemas import FilterStatus, NewsPage, NewsRead, ObservationRead, Page
from src.service import event_service
from src.service.news_service import (
    NewsInUse, NewsNotFound, delete_news_items, get_news_history,
    list_news as list_news_records, require_news_item,
)


router = APIRouter(dependencies=[Depends(authenticate)])


@router.get("/news", response_model=NewsPage, tags=["资讯"])
async def list_news(request: Request, category: str | None = None, status: FilterStatus | None = "kept", source_id: str | None = None,
                    group_by_category: bool = False,
                    run_id: UUID | None = None,
                    bucket: Literal["all", "active", "archived", "expired"] = "all",
                    q: Annotated[str | None, Query(min_length=1, max_length=200)] = None,
                    limit: Limit = 20, offset: Offset = 0):
    return await list_news_records(request.app.state.sessions, category=category, status=status, source_id=source_id, bucket=bucket,
                                   q=q, limit=limit, offset=offset, owner_id=request.state.owner_id,
                                   group_by_category=group_by_category, include_tasks=True, run_id=run_id)

@router.get("/news/{news_item_id}", response_model=NewsRead, tags=["资讯"])
async def news_detail(request: Request, news_item_id: UUID):
    try:
        return await require_news_item(request.app.state.sessions, news_item_id, owner_id=request.state.owner_id)
    except NewsNotFound:
        raise HTTPException(404, "资讯不存在") from None


@router.delete("/news/{news_item_id}", status_code=204, tags=["资讯"])
async def remove_news(request: Request, news_item_id: UUID):
    try:
        await delete_news_items(
            request.app.state.sessions, [news_item_id], owner_id=request.state.owner_id)
    except NewsNotFound:
        raise HTTPException(404, "资讯不存在") from None
    except NewsInUse as exc:
        raise HTTPException(409, str(exc)) from None
    return Response(status_code=204, headers={"Cache-Control": "no-store"})


@router.get("/news/{news_item_id}/observations", response_model=Page[ObservationRead], tags=["资讯"])
async def history(request: Request, news_item_id: UUID, source_id: str | None = None,
                  limit: Limit = 20, offset: Offset = 0):
    try:
        return await get_news_history(request.app.state.sessions, news_item_id, source_id=source_id,
                                      limit=limit, offset=offset, owner_id=request.state.owner_id)
    except NewsNotFound:
        raise HTTPException(404, "资讯不存在") from None

@router.post("/events", tags=["事件"])
async def create_event(request: Request):
    raise HTTPException(410, "持续追踪已停用，请通过新建 AI 调查分析具体事件")


@router.get("/events", tags=["事件"])
async def events_list(request: Request, limit: Limit = 20, offset: Offset = 0):
    return await event_service.list_events(request.app.state.sessions, limit, offset, owner_id=request.state.owner_id)


@router.get("/events/{event_id}", tags=["事件"])
async def event_detail(request: Request, event_id: UUID):
    try:
        return await event_service.event_detail(request.app.state.sessions, event_id, owner_id=request.state.owner_id)
    except event_service.EventNotFound:
        raise HTTPException(404, "事件不存在") from None


@router.post("/events/{event_id}/refresh", tags=["事件"])
async def refresh_event(request: Request, event_id: UUID):
    raise HTTPException(410, "持续追踪已停用，请通过新建 AI 调查分析具体事件")
