"""资讯库接口。"""
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from src.api.auth import Limit, Offset, authenticate
from src.contracts.schemas import FilterStatus, NewsClearResult, NewsPage, NewsRead, ObservationRead, Page
from src.news.library import (
    NewsNotFound, clear_news_items, delete_news_items, get_news_history,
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


@router.delete("/news", response_model=NewsClearResult, tags=["资讯"])
async def clear_news(request: Request):
    """一键清空当前账户的资讯库；已关联历史事件的资讯保留。"""
    return await clear_news_items(request.app.state.sessions, owner_id=request.state.owner_id)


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
    return Response(status_code=204, headers={"Cache-Control": "no-store"})


@router.get("/news/{news_item_id}/observations", response_model=Page[ObservationRead], tags=["资讯"])
async def history(request: Request, news_item_id: UUID, source_id: str | None = None,
                  limit: Limit = 20, offset: Offset = 0):
    try:
        return await get_news_history(request.app.state.sessions, news_item_id, source_id=source_id,
                                      limit=limit, offset=offset, owner_id=request.state.owner_id)
    except NewsNotFound:
        raise HTTPException(404, "资讯不存在") from None
