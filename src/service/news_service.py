"""资讯读取、筛选结果及采集观察历史查询；供 API、工作流和 Agent 工具共用。"""
from uuid import UUID
from datetime import timedelta
from config.api_settings import RetentionSettings

from sqlalchemy import case, func, or_, select, update, Text
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import fetch_page, now
from src.db.tables import collection_observations, news_items, processing_runs, events, event_news
from src.news.filter import FilterOutcome
from src.news.parse import NewsItem, normalize_url


class NewsNotFound(LookupError):
    """请求的资讯不存在。"""


async def load_kept_news(session: AsyncSession, run_id: UUID, owner_id=None) -> list[NewsItem]:
    query = select(
        collection_observations, news_items.c.title, news_items.c.url,
        news_items.c.content, news_items.c.source_excerpt, news_items.c.author,
        news_items.c.published_at, news_items.c.source_updated_at, news_items.c.version_summary,
        collection_observations.c.source_id.label("source"),
    ).join(news_items).where(
        collection_observations.c.run_id == run_id,
        collection_observations.c.filter_status == "kept",
    )
    if owner_id is not None:
        query = query.where(news_items.c.owner_id == owner_id)
    rows = (await session.execute(query.order_by(collection_observations.c.position))).mappings()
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
        news_items.c.owner_id == owner_id, news_items.c.filter_status != "pending"))).mappings().one_or_none()
    return dict(row) if row is not None else None


async def find_news_url(sessions, url, *, owner_id=None):
    """同一用户按规范化 URL 查找；优先取有正文的最新资讯。"""
    normalized = normalize_url(url)
    async with sessions() as session:
        row = (await session.execute(select(news_items).where(
            news_items.c.owner_id == owner_id, news_items.c.normalized_url == normalized,
            news_items.c.filter_status != "pending",
        ).order_by(news_items.c.content.op("~")(r"\S").desc(),
                   news_items.c.last_seen_at.desc(), news_items.c.id).limit(1))).mappings().one_or_none()
        return dict(row) if row is not None else None


def age_filter(bucket, policy, stamp):
    archive = stamp - timedelta(days=policy.archive_days)
    expire = stamp - timedelta(days=policy.expire_days)
    seen = news_items.c.last_seen_at
    return {"active": seen > archive, "archived": (seen <= archive) & (seen > expire),
            "expired": seen <= expire}[bucket]


async def cleanup_expired_news(sessions, policy=None, batch=500):
    """后台按批清理过期大字段。保留观察、事件版本、报告引用与执行中账户的数据。"""
    policy = policy or RetentionSettings()
    if not policy.cleanup_enabled:
        return 0
    from src.db.news_archive import expire, configured
    import asyncio
    if configured():
        await asyncio.to_thread(expire,policy.expire_days,batch)
    stamp = now()
    item = news_items.c
    run = processing_runs.c
    protected = [
        select(events.c.id).where(events.c.seed_news_id == item.id).exists(),
        select(event_news.c.event_id).where(event_news.c.news_item_id == item.id).exists(),
        select(run.id).where(run.owner_id.is_not_distinct_from(item.owner_id),
            or_(run.status.in_(["queued", "running"]),
                run.summary["sources"].contains(func.jsonb_build_array(
                    func.jsonb_build_object("news_item_id", item.id.cast(Text)))))).exists(),
    ]
    eligible = [age_filter("expired", policy, stamp), item.purged_at.is_(None),
                or_(item.content != "", item.source_excerpt != "", item.ai_summary.is_not(None),
                    item.version_summary != ""), ~or_(*protected)]
    async with sessions.begin() as session:
        ids = list(await session.scalars(select(item.id).where(*eligible)
            .order_by(item.last_seen_at, item.id).limit(batch).with_for_update(skip_locked=True)))
        if not ids:
            return 0
        changed = await session.execute(update(news_items).where(item.id.in_(ids), *eligible)
            .values(content="", source_excerpt="", ai_summary=None, version_summary="", purged_at=stamp))
        return changed.rowcount


async def list_news(sessions, *, status, source_id, q, limit, offset, search_field="title",
                    published_after=None, published_before=None, exclude_ids=None, owner_id=None, bucket="all", category=None):
    conditions = [news_items.c.owner_id == owner_id, news_items.c.filter_status != "pending"]
    if category:
        conditions.append(news_items.c.tags.contains([category]))
    if bucket != "all":
        conditions.append(age_filter(bucket, RetentionSettings(), now()))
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
    ).join(processing_runs).where(
        processing_runs.c.owner_id == owner_id,
        collection_observations.c.filter_status != "pending",
    ).group_by(
        collection_observations.c.source_id).subquery()
    return await fetch_page(sessions, select(grouped).order_by(grouped.c.source_id),
        select(func.count()).select_from(grouped), limit=limit, offset=offset)


async def list_observations(sessions, news_item_id, *, source_id, limit, offset, owner_id=None):
    conditions = [collection_observations.c.news_item_id == news_item_id,
        collection_observations.c.filter_status != "pending",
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
        if row is not None:
            row["event_id"] = await session.scalar(select(events.c.id).where(
                events.c.owner_id == owner_id, events.c.seed_news_id == news_item_id))
    if row is None:
        raise NewsNotFound(news_item_id)
    return row


async def get_news_history(sessions, news_item_id, *, source_id, limit, offset, owner_id=None):
    await require_news_item(sessions, news_item_id, owner_id=owner_id)
    return await list_observations(sessions, news_item_id, source_id=source_id,
                                   limit=limit, offset=offset, owner_id=owner_id)


async def search_news_ranked(sessions, *, query, search_field="all", source_id=None,
                             published_after=None, published_before=None, limit=5, offset=0,
                             candidates=None, owner_id=None):
    """合并本人库内资讯与本次候选，按词覆盖、字段权重、观察时间和 ID 稳定分页。"""
    from src.news.search import FIELD_WEIGHTS, query_terms, rank_key, relevance, search_fields
    terms, fields = query_terms(query), search_fields(search_field)
    staged = {}
    for key, item in (candidates or {}).items():
        row = {**item.model_dump(), "id": key, "url": str(item.url), "source_id": item.source,
               "filter_status": "candidate", "last_seen_at": item.observed_at}
        if source_id is not None and item.source != source_id:
            continue
        if published_after and (item.published_at is None or item.published_at < published_after):
            continue
        if published_before and (item.published_at is None or item.published_at > published_before):
            continue
        row["relevance"] = relevance(row, terms, fields)
        if row["relevance"]:
            staged[key] = row
    conditions = [news_items.c.owner_id == owner_id, news_items.c.filter_status != "pending"]
    # 仅排除实际匹配的候选，避免残缺候选遮蔽数据库中相同 ID 的完整正文。
    if staged:
        conditions.append(news_items.c.id.not_in([UUID(key) for key in staged]))
    if source_id is not None:
        conditions.append(select(collection_observations.c.news_item_id).where(
            collection_observations.c.news_item_id == news_items.c.id,
            collection_observations.c.source_id == source_id).exists())
    if published_after is not None:
        conditions.append(news_items.c.published_at >= published_after)
    if published_before is not None:
        conditions.append(news_items.c.published_at <= published_before)
    score = 0
    for term in terms:
        matches = [(func.lower(news_items.c[field]).contains(term, autoescape=True), FIELD_WEIGHTS[field])
                   for field in fields]
        score += case((or_(*(match for match, _ in matches)), 1000), else_=0)
        score += sum(case((match, weight), else_=0) for match, weight in matches)
    conditions.append(score > 0)
    ranking = select(news_items.c.id, news_items.c.last_seen_at, score.label("relevance")).where(
        *conditions).order_by(score.desc(), news_items.c.last_seen_at.desc(), news_items.c.id)
    async with sessions() as session:
        total = (await session.execute(select(func.count()).select_from(news_items).where(*conditions))).scalar_one()
        # 大偏移只读取排名元数据，完整正文仅为最终选中的至多 limit 条读取。
        saved = [dict(row) for row in (await session.execute(ranking.limit(offset + limit))).mappings()]
        ranked = sorted([*staged.values(), *saved], key=rank_key)[offset:offset + limit]
        ids = [row["id"] for row in ranked if str(row["id"]) not in staged]
        rows = (await session.execute(select(news_items).where(
            news_items.c.owner_id == owner_id, news_items.c.id.in_(ids)))).mappings().all() if ids else []
    saved_items = {str(row["id"]): dict(row) for row in rows}
    items = [row if str(row["id"]) in staged else {**saved_items[str(row["id"])],
             "relevance": row["relevance"]} for row in ranked]
    return {"items": items, "total": total + len(staged), "limit": limit, "offset": offset,
            "terms": terms, "search_mode": "any_terms", "order": "relevance_then_observed_time"}
