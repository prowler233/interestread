"""资讯读取、筛选结果及采集观察历史查询；供 API、工作流和 Agent 工具共用。"""
from uuid import UUID

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import fetch_page
from src.db.tables import collection_observations, news_items, processing_runs
from src.news.filter import FilterOutcome
from src.news.parse import NewsItem


class NewsNotFound(LookupError):
    """请求的资讯不存在。"""


async def load_kept_news(session: AsyncSession, run_id: UUID) -> list[NewsItem]:
    rows = (await session.execute(select(
        collection_observations, news_items.c.title, news_items.c.url,
        news_items.c.content, news_items.c.source_excerpt, news_items.c.author,
        news_items.c.published_at, news_items.c.source_updated_at, news_items.c.version_summary,
        collection_observations.c.source_id.label("source"),
    ).join(news_items).where(
        collection_observations.c.run_id == run_id,
        collection_observations.c.filter_status == "kept",
    ).order_by(collection_observations.c.position))).mappings()
    return [NewsItem.model_validate(row) for row in rows]


async def load_filter_outcomes(session: AsyncSession, run_id: UUID) -> list[FilterOutcome]:
    query = select(collection_observations).where(collection_observations.c.run_id == run_id).order_by(
        collection_observations.c.position,
    )
    rows = (await session.execute(query)).mappings()
    return [FilterOutcome(index=row["position"] - 1, status=row["filter_status"],
        reason=row["filter_reason"], tags=row["tags"], summary=row["ai_summary"],
        identity=str(row["news_item_id"]) if row["filter_status"] == "kept" else None) for row in rows]


async def load_news_item(session: AsyncSession, news_item_id: UUID, *, owner_id=None) -> dict | None:
    """查看及后续分析的完整资讯入口，不需要连接采集记录表。"""
    row = (await session.execute(select(news_items).where(news_items.c.id == news_item_id,
        news_items.c.owner_id == owner_id))).mappings().one_or_none()
    return dict(row) if row is not None else None


async def list_news(sessions, *, status, source_id, q, limit, offset, search_field="title",
                    published_after=None, published_before=None, exclude_ids=None, owner_id=None):
    conditions = [news_items.c.owner_id == owner_id]
    if exclude_ids:
        conditions.append(news_items.c.id.not_in([UUID(str(value)) for value in exclude_ids]))
    if status is not None:
        conditions.append(news_items.c.filter_status == status)
    if source_id is not None:
        # 资讯主表只记录最近来源，按全部采集记录筛选才不会漏掉早期来源。
        conditions.append(select(collection_observations.c.news_item_id).where(
            collection_observations.c.news_item_id == news_items.c.id,
            collection_observations.c.source_id == source_id).exists())
    if q is not None:
        fields = {"title": (news_items.c.title,), "content": (news_items.c.content,),
                  "all": (news_items.c.title, news_items.c.source_excerpt, news_items.c.content)}
        if search_field not in fields:
            raise ValueError("未知的资讯搜索范围")
        conditions.append(or_(*(column.icontains(q, autoescape=True) for column in fields[search_field])))
    if published_after is not None:
        conditions.append(news_items.c.published_at >= published_after)
    if published_before is not None:
        conditions.append(news_items.c.published_at <= published_before)
    query = select(news_items).where(*conditions).order_by(news_items.c.last_seen_at.desc(), news_items.c.id)
    count = select(func.count()).select_from(news_items).where(*conditions)
    return await fetch_page(sessions, query, count, limit=limit, offset=offset)


async def list_news_sources(sessions, *, limit, offset, owner_id=None):
    """列出实际采集过的来源及覆盖范围，不读取可能含凭据的来源配置。"""
    grouped = select(collection_observations.c.source_id,
        func.count(func.distinct(collection_observations.c.news_item_id)).label("news_count"),
        func.min(collection_observations.c.observed_at).label("first_observed_at"),
        func.max(collection_observations.c.observed_at).label("last_observed_at")
    ).join(processing_runs).where(processing_runs.c.owner_id == owner_id).group_by(
        collection_observations.c.source_id).subquery()
    return await fetch_page(sessions, select(grouped).order_by(grouped.c.source_id),
        select(func.count()).select_from(grouped), limit=limit, offset=offset)


async def list_observations(sessions, news_item_id, *, source_id, limit, offset, owner_id=None):
    conditions = [collection_observations.c.news_item_id == news_item_id,
        collection_observations.c.run_id.in_(select(processing_runs.c.id).where(processing_runs.c.owner_id == owner_id))]
    if source_id is not None:
        conditions.append(collection_observations.c.source_id == source_id)
    query = select(collection_observations).where(*conditions).order_by(
        collection_observations.c.observed_at.desc().nulls_last(),
        collection_observations.c.run_id, collection_observations.c.position,
    )
    count = select(func.count()).select_from(collection_observations).where(*conditions)
    return await fetch_page(sessions, query, count, limit=limit, offset=offset)


async def require_news_item(sessions, news_item_id, *, owner_id=None):
    async with sessions() as session:
        row = await load_news_item(session, news_item_id, owner_id=owner_id)
    if row is None:
        raise NewsNotFound(news_item_id)
    return row


async def get_news_history(sessions, news_item_id, *, source_id, limit, offset, owner_id=None):
    await require_news_item(sessions, news_item_id, owner_id=owner_id)
    return await list_observations(sessions, news_item_id, source_id=source_id,
                                   limit=limit, offset=offset, owner_id=owner_id)
