"""资讯读取、筛选结果及采集观察历史查询；供 API、工作流和 Agent 工具共用。"""
import logging
from uuid import UUID
from datetime import timedelta
from src.news.settings import RetentionSettings

from sqlalchemy import case, cast, delete, false, func, literal, or_, select, true, update, Text
from src.db.mysql import JSONDocument as JSONB
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import fetch_page, now
from src.db.mysql import uuid_text
from src.news.storage import expand_news
from src.db.tables import collection_observations, news_items, processing_runs
from src.workflow.filter import FilterOutcome
from src.news.models import NewsItem
from src.news.identity import normalize_url


logger = logging.getLogger(__name__)


class NewsNotFound(LookupError):
    """请求的资讯不存在。"""


async def hydrate_news_rows(rows, owner_id):
    """为分析补齐本人缓存正文，不向资讯表回写。"""
    from src.news.content_cache import hydrate
    expanded = [expand_news(row) for row in rows]
    items = [NewsItem.model_validate({**row, "source": row["source_id"]}) for row in expanded]
    hydrated = await hydrate(items, owner_id)
    return [{**row, "content": item.content, "content_length": len(item.content)}
            for row, item in zip(expanded, hydrated, strict=True)]


async def load_kept_news(session: AsyncSession, run_id: UUID, owner_id=None) -> list[NewsItem]:
    query = select(
        collection_observations, news_items.c.title, news_items.c.url,
        news_items.c.source_excerpt, news_items.c.source_details.label("item_details"),
        news_items.c.published_at,
        collection_observations.c.source_id.label("source"),
    ).join(news_items).where(
        collection_observations.c.run_id == run_id,
        collection_observations.c.filter_status == "kept",
    )
    if owner_id is not None:
        query = query.where(news_items.c.owner_id == owner_id)
    rows = (await session.execute(query.order_by(collection_observations.c.position))).mappings()
    return [NewsItem.model_validate({**row, "source_details": {
        **row["item_details"], **row["source_details"]}}) for row in rows]


async def load_filter_outcomes(session: AsyncSession, run_id: UUID) -> list[FilterOutcome]:
    query = select(collection_observations).where(collection_observations.c.run_id == run_id).order_by(
        collection_observations.c.position,
    )
    rows = (await session.execute(query)).mappings()
    return [FilterOutcome(index=row["position"] - 1, status=row["filter_status"],
        reason=row["filter_reason"], tags=row["tags"], summary=row["ai_summary"],
        identity=str(row["news_item_id"]) if row["filter_status"] == "kept" else None) for row in rows]


async def load_news_item(session: AsyncSession, news_item_id: UUID, *, owner_id=None) -> dict | None:
    """查看及后续分析的资讯元数据入口。"""
    row = (await session.execute(select(news_items).where(news_items.c.id == news_item_id,
        news_items.c.owner_id == owner_id, news_items.c.filter_status != "pending"))).mappings().one_or_none()
    return expand_news(row) if row is not None else None


async def find_news_url(sessions, url, *, owner_id=None):
    """同一用户按规范化 URL 查找资讯元数据。"""
    normalized = normalize_url(url)
    async with sessions() as session:
        row = (await session.execute(select(news_items).where(
            news_items.c.owner_id == owner_id, news_items.c.normalized_url == normalized,
            news_items.c.filter_status != "pending",
        ).order_by(news_items.c.last_seen_at.desc(), news_items.c.id).limit(1))).mappings().one_or_none()
        return expand_news(row) if row is not None else None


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
    stamp = now()
    item = news_items.c
    run = processing_runs.c
    protected = [
        select(run.id).where(run.owner_id.is_not_distinct_from(item.owner_id),
            or_(run.status.in_(["queued", "running", "paused"]),
                run.summary["sources"].contains(func.jsonb_build_array(
                    func.jsonb_build_object("news_item_id", uuid_text(item.id)))))).exists(),
    ]
    eligible = [age_filter("expired", policy, stamp), item.purged_at.is_(None),
                or_(item.source_excerpt != "", item.ai_summary.is_not(None)), ~or_(*protected)]
    async with sessions.begin() as session:
        ids = list(await session.scalars(select(item.id).where(*eligible)
            .order_by(item.last_seen_at, item.id).limit(batch).with_for_update(skip_locked=True)))
        if not ids:
            return 0
        changed = await session.execute(update(news_items).where(item.id.in_(ids), *eligible)
            .values(source_excerpt="", ai_summary=None, purged_at=stamp))
        return changed.rowcount


async def list_news(sessions, *, status, source_id, q, limit, offset, search_field="title",
                    published_after=None, published_before=None, exclude_ids=None, owner_id=None, bucket="all", category=None,
                    group_by_category=False, include_tasks=False, run_id=None):
    observations = collection_observations
    historical = func.jsonb_array_elements_text(observations.c.tags).table_valued("tag").render_derived()
    history_query = select(observations.c.news_item_id,
        func.jsonb_agg(func.distinct(historical.c.tag)).label("history_tags")).select_from(
        observations.join(processing_runs).join(historical, true())).where(
        processing_runs.c.owner_id == owner_id,
        observations.c.filter_status == "kept")
    if run_id is not None:
        history_query = history_query.where(observations.c.run_id == run_id)
    history_rows = history_query.group_by(observations.c.news_item_id).subquery("observed_tags")
    history = history_rows.c.history_tags
    tag_values = func.jsonb_array_elements_text(news_items.c.tags.op("||")(
        func.coalesce(history, cast(literal("[]"), JSONB)))).table_valued("tag").render_derived()
    all_tags = select(func.coalesce(func.jsonb_agg(func.distinct(tag_values.c.tag)), cast(literal("[]"), JSONB)))\
        .select_from(tag_values).correlate(news_items).scalar_subquery().cast(JSONB)
    if run_id is not None:
        all_tags = func.coalesce(history, cast(literal("[]"), JSONB)).cast(JSONB)
    library = select(*[column for column in news_items.c if column.name != "tags"],
                     all_tags.label("tags")).select_from(news_items.outerjoin(
                         history_rows, history_rows.c.news_item_id == news_items.c.id)).subquery("library_news")
    n = library.c
    conditions = [n.owner_id == owner_id, n.filter_status != "pending"]
    if run_id is not None:
        conditions.append(select(observations.c.news_item_id).where(observations.c.news_item_id == n.id,
            observations.c.run_id == run_id, observations.c.filter_status == "kept").exists())
    if category:
        conditions.append(n.tags.contains([category]))
    if bucket != "all":
        policy, stamp = RetentionSettings(), now()
        age = {"active": n.last_seen_at > stamp - timedelta(days=policy.archive_days),
               "archived": (n.last_seen_at <= stamp - timedelta(days=policy.archive_days)) &
                           (n.last_seen_at > stamp - timedelta(days=policy.expire_days)),
               "expired": n.last_seen_at <= stamp - timedelta(days=policy.expire_days)}
        conditions.append(age[bucket])
    if exclude_ids:
        conditions.append(n.id.not_in([UUID(str(value)) for value in exclude_ids]))
    if status is not None:
        conditions.append(n.filter_status == status)
    if source_id is not None:
        # 资讯主表只记录最近来源，按全部采集记录筛选才不会漏掉早期来源。
        conditions.append(select(collection_observations.c.news_item_id).where(
            collection_observations.c.news_item_id == n.id,
            collection_observations.c.source_id == source_id).exists())
    if q is not None:
        fields = {"title": (n.title,), "content": (),
                  "all": (n.title, n.source_excerpt)}
        if search_field not in fields:
            raise ValueError("未知的资讯搜索范围")
        conditions.append(or_(false(), *(column.icontains(q, autoescape=True) for column in fields[search_field])))
    if published_after is not None:
        conditions.append(n.published_at >= published_after)
    if published_before is not None:
        conditions.append(n.published_at <= published_before)
    query = select(library).where(*conditions).order_by(n.last_seen_at.desc(), n.id)
    unique_count = select(func.count()).select_from(library).where(*conditions)
    count = unique_count
    if group_by_category:
        categories = func.jsonb_array_elements_text(n.tags).table_valued("category").render_derived().lateral()
        label = func.coalesce(categories.c.category, "未分类")
        query = select(library, label.label("category")).select_from(library.outerjoin(categories, true())).where(*conditions)
        if category:
            query = query.where(label == category)
        count = select(func.count()).select_from(query.subquery())
        query = query.order_by(label, n.last_seen_at.desc(), n.id)
    page = await fetch_page(sessions, query, count, limit=limit, offset=offset)
    async with sessions() as session:
        if group_by_category:
            page["unique_total"] = await session.scalar(unique_count)
        if include_tasks:
            await attach_news_tasks(session, page["items"], owner_id)
    return page


async def attach_news_tasks(session, items, owner_id):
    """从已有采集观察关联任务，不增加持久化字段或重复资讯。"""
    if not items:
        return
    o, r = collection_observations.c, processing_runs.c
    title = func.coalesce(r.config_snapshot["analysis"]["question"].astext,
                          r.config_snapshot["filter"]["keyword"]["name"].astext, "采集任务")
    rows = (await session.execute(select(o.news_item_id, o.run_id, o.tags, r.started_at,
        func.left(title, 96).label("task_title"), func.coalesce(r.config_snapshot["execution"]["task_type"].astext,
        "workflow").label("task_type")).select_from(collection_observations.join(processing_runs)).where(
        o.news_item_id.in_([item["id"] for item in items]), r.owner_id == owner_id, o.filter_status == "kept")
        .order_by(r.started_at.desc(), o.run_id))).mappings().all()
    tasks = {}
    for row in rows:
        entry = tasks.setdefault(row["news_item_id"], {})
        task = entry.setdefault(row["run_id"], {"run_id": row["run_id"], "task_title": row["task_title"],
            "task_type": row["task_type"], "started_at": row["started_at"], "categories": []})
        task["categories"] = list(dict.fromkeys([*task["categories"], *row["tags"]]))
    for item in items:
        item["tasks"] = list(tasks.get(item["id"], {}).values())
        item["tags"] = list(dict.fromkeys([*item["tags"],
            *[tag for task in item["tasks"] for tag in task["categories"]]]))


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
            await attach_news_tasks(session, [row], owner_id)
    if row is None:
        raise NewsNotFound(news_item_id)
    return row


async def delete_news_items(sessions, news_ids, *, owner_id=None):
    """删除本人资讯及采集观察。"""
    ids = list(dict.fromkeys(news_ids))
    if not ids:
        return []
    async with sessions() as session:
        existing = (await session.execute(select(
            news_items.c.id, news_items.c.owner_id
        ).where(news_items.c.id.in_(ids)))).mappings().all()
    for row in existing:
        if row["owner_id"] != owner_id:
            raise NewsNotFound(row["id"])
    existing_ids = {row["id"] for row in existing}
    if not existing_ids:
        return []
    async with sessions.begin() as session:
        await session.execute(delete(collection_observations).where(
            collection_observations.c.news_item_id.in_(existing_ids)))
        deleted = (await session.execute(delete(news_items).where(
            news_items.c.id.in_(existing_ids), news_items.c.owner_id == owner_id)
            .returning(news_items.c.id))).scalars().all()
    return list(deleted)


async def clear_news_items(sessions, *, owner_id=None):
    """清空本人资讯库：删除全部资讯及其采集观察，返回实际删除数量；任务和报告保留。"""
    item = news_items.c
    async with sessions.begin() as session:
        rows = (await session.execute(select(item.id, item.normalized_url).where(
            item.owner_id == owner_id).with_for_update())).mappings().all()
        if not rows:
            return {"deleted": 0}
        targets = list(rows)
        target_ids = [row["id"] for row in targets]
        await session.execute(delete(collection_observations).where(
            collection_observations.c.news_item_id.in_(target_ids)))
        await session.execute(delete(news_items).where(
            news_items.c.id.in_(target_ids), news_items.c.owner_id == owner_id))
    if targets:
        try:
            from src.news.content_cache import UserContentCache
            cache = UserContentCache()
            try:
                await cache.delete_urls(owner_id, [row["normalized_url"] for row in targets])
            finally:
                await cache.close()
        except Exception:
            logger.warning("news_clear_content_cache_failed", exc_info=True)
    return {"deleted": len(target_ids)}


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
    candidates = dict(candidates or {})
    cached_rows = {}
    if "content" in fields:
        from src.news.content_cache import UserContentCache
        cache = UserContentCache()
        try:
            pages = await cache.pages(owner_id)
        finally:
            await cache.close()
        if pages:
            query_cache = select(news_items).where(news_items.c.owner_id == owner_id,
                news_items.c.normalized_url.in_(pages), news_items.c.filter_status != "pending")
            if source_id is not None:
                query_cache = query_cache.where(select(collection_observations.c.news_item_id).where(
                    collection_observations.c.news_item_id == news_items.c.id,
                    collection_observations.c.source_id == source_id).exists())
            async with sessions() as session:
                rows = (await session.execute(query_cache)).mappings().all()
            for row in rows:
                key = str(row["id"])
                if key not in candidates or not candidates[key].content.strip():
                    cached_rows[key] = {**expand_news(row), "content": pages[row["normalized_url"]]["content"]}
                    candidates[key] = NewsItem.model_validate({**cached_rows[key], "source": row["source_id"],
                                                              "observed_at": row["last_seen_at"]})
    staged = {}
    for key, item in candidates.items():
        row = cached_rows.get(key) or {**item.model_dump(), "id": key, "url": str(item.url), "source_id": item.source,
                                      "filter_status": "candidate", "last_seen_at": item.observed_at}
        if source_id is not None and key not in cached_rows and item.source != source_id:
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
    score = literal(0)
    scored = False
    for term in terms:
        matches = [(func.lower(news_items.c[field]).contains(term, autoescape=True), FIELD_WEIGHTS[field])
                   for field in fields if field in news_items.c]
        if not matches:
            continue
        scored = True
        score += case((or_(*(match for match, _ in matches)), 1000), else_=0)
        score += sum(case((match, weight), else_=0) for match, weight in matches)
    ordering = (score.desc(), news_items.c.last_seen_at.desc(), news_items.c.id)
    if scored:
        conditions.append(score > 0)
    else:
        # A bare bound parameter is treated as an ORDER BY column ordinal by MySQL.
        ordering = (news_items.c.last_seen_at.desc(), news_items.c.id)
    ranking = select(news_items.c.id, news_items.c.last_seen_at, score.label("relevance")).where(
        *conditions).order_by(*ordering)
    async with sessions() as session:
        total = (await session.execute(select(func.count()).select_from(news_items).where(*conditions))).scalar_one()
        # 大偏移只读取排名元数据，完整正文仅为最终选中的至多 limit 条读取。
        saved = [dict(row) for row in (await session.execute(ranking.limit(offset + limit))).mappings()]
        ranked = sorted([*staged.values(), *saved], key=rank_key)[offset:offset + limit]
        ids = [row["id"] for row in ranked if str(row["id"]) not in staged]
        rows = (await session.execute(select(news_items).where(
            news_items.c.owner_id == owner_id, news_items.c.id.in_(ids)))).mappings().all() if ids else []
    saved_items = {str(row["id"]): expand_news(row) for row in rows}
    items = [row if str(row["id"]) in staged else {**saved_items[str(row["id"])],
             "relevance": row["relevance"]} for row in ranked]
    items = await hydrate_news_rows(items, owner_id)
    return {"items": items, "total": total + len(staged), "limit": limit, "offset": offset,
            "terms": terms, "search_mode": "any_terms", "order": "relevance_then_observed_time"}
