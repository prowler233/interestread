"""入库：采集中分批写入 pending，本轮结束时原子写入最终状态。

写入前校验 worker 执行权；正常排除的资讯保留观察结果，但不计为执行异常。
错误明细由 db/failures.py 独立保存。"""
import hashlib
from datetime import datetime
from uuid import UUID

from sqlalchemy import case, delete, func, insert, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import ExecutionLost, guard, now
from src.db.tables import collection_observations, news_items, processing_runs
from src.news.enrich import item_identity
from src.news.parse import normalize_url


_PRESERVE_NONEMPTY = {"content", "source_excerpt", "author", "published_at", "source_updated_at", "version_summary"}
_CURRENT_RUN_FIELDS = {"filter_status", "filter_reason", "tags", "ai_summary", "last_run_id", "normalized_url"}


def _content_hash(content: str) -> str | None:
    cleaned = " ".join(content.split())
    return hashlib.sha256(cleaned.encode("utf-8")).hexdigest() if cleaned else None


def _news_values(item, item_id, owner_id, run_id, stamp, *, status, reason, tags, summary):
    observed = item.observed_at or stamp
    return {
        "id": item_id, "owner_id": owner_id,
        **item.model_dump(exclude={"source", "url", "observed_at"}),
        "url": str(item.url), "normalized_url": normalize_url(str(item.url)),
        "source_id": item.source,
        "filter_status": status, "filter_reason": reason,
        "tags": tags, "ai_summary": summary, "last_run_id": run_id,
        "first_seen_at": observed, "last_seen_at": observed,
    }


def _merge_identity(identities, item_id, values):
    """同一批同 URL 的多条观察合并为一条资讯主表记录。"""
    def empty(field, value):
        if field in {"content", "source_excerpt", "version_summary", "author"} and isinstance(value, str):
            return not value.strip()
        return value in (None, "")

    previous = identities.get(item_id)
    if not previous:
        identities[item_id] = values
        return
    for field in _PRESERVE_NONEMPTY:
        if (values["last_seen_at"] >= previous["last_seen_at"]
                and empty(field, values[field]) and not empty(field, previous.get(field))):
            values[field] = previous[field]
    first_seen = min(previous["first_seen_at"], values["first_seen_at"])
    if previous["last_seen_at"] > values["last_seen_at"]:
        older = values
        values = dict(previous)
        for field in _PRESERVE_NONEMPTY:
            if empty(field, values[field]) and not empty(field, older.get(field)):
                values[field] = older[field]
    values["first_seen_at"] = first_seen
    identities[item_id] = values


def _observation_values(item, run_id, position, item_id, outcome, *, status, reason, tags, summary):
    return {
        "run_id": run_id, "position": position, "news_item_id": item_id,
        "channel": item.channel, "source_id": item.source, "source_item_id": item.source_item_id,
        "rank": item.rank,
        "observed_at": item.observed_at or now(),
        "content_hash": _content_hash(item.content),
        "source_position": item.source_position,
        "filter_status": status, "filter_reason": reason, "tags": tags, "ai_summary": summary,
    }


async def _upsert_news_items(session: AsyncSession, identities) -> None:
    if not identities:
        return
    statement = pg_insert(news_items)
    updates = {}
    for column in news_items.columns:
        name = column.name
        if name in ("id", "owner_id", "first_seen_at", "last_seen_at", "content_length"):
            continue
        incoming = statement.excluded[name]
        if name in _PRESERVE_NONEMPTY:
            incoming = func.coalesce(
                func.nullif(func.btrim(incoming), "")
                if name in {"content", "source_excerpt", "author", "version_summary"}
                else incoming,
                column,
            )
        if name in _CURRENT_RUN_FIELDS:
            # 本轮的状态字段不能被旧时间戳保留成 pending 或旧轮次结果。
            updates[name] = incoming
        else:
            updates[name] = case(
                (statement.excluded.last_seen_at >= news_items.c.last_seen_at, incoming),
                else_=column,
            )
    updates.update(
        first_seen_at=func.least(news_items.c.first_seen_at, statement.excluded.first_seen_at),
        last_seen_at=func.greatest(news_items.c.last_seen_at, statement.excluded.last_seen_at),
    )
    upsert = statement.on_conflict_do_update(index_elements=[news_items.c.id], set_=updates)
    await session.execute(upsert, [identities[key] for key in sorted(identities)])


async def _upsert_observations(session: AsyncSession, observations) -> None:
    if not observations:
        return
    statement = pg_insert(collection_observations)
    updates = {
        column.name: statement.excluded[column.name]
        for column in collection_observations.columns
        if column.name not in ("run_id", "position")
    }
    await session.execute(statement.on_conflict_do_update(
        index_elements=[collection_observations.c.run_id, collection_observations.c.position],
        set_=updates,
    ), observations)


async def save_pending_batch(session: AsyncSession, run_id: UUID, entries, *,
                             owner_id: UUID | None = None, collected_at: datetime | None = None) -> None:
    """分批写入待处理资讯和观察，重复批次可幂等更新。调用方负责事务与执行权校验。"""
    entries = sorted(((int(position), item) for position, item in entries), key=lambda row: row[0])
    if not entries:
        return
    if len({position for position, _ in entries}) != len(entries):
        raise ValueError("待处理观察位置重复")
    if owner_id is None:
        owner_id = (await session.execute(select(processing_runs.c.owner_id).where(
            processing_runs.c.id == run_id))).scalar_one()
    stamp = collected_at or now()
    identities = {}
    observations = []
    for position, item in entries:
        if position < 1:
            raise ValueError("观察位置必须从 1 开始")
        item_id = item_identity(item, owner_id)
        values = _news_values(item, item_id, owner_id, run_id, stamp, status="pending",
                              reason="采集中，待处理", tags=[], summary=None)
        _merge_identity(identities, item_id, values)
        observations.append(_observation_values(item, run_id, position, item_id, None,
                                                status="pending", reason="采集中，待处理", tags=[], summary=None))
    await _upsert_news_items(session, identities)
    await _upsert_observations(session, observations)


async def save_collected_news(session: AsyncSession, run_id: UUID, collected_at: datetime,
                              accepted, originals, outcomes, *, kept_only=False) -> None:
    """保存本轮最终资讯和观察记录；事务由调用方管理。"""
    if sorted(o.index for o in outcomes) != list(range(len(originals))):
        raise ValueError("筛选结果没有完整对应候选资讯")
    if sum(o.status == "kept" for o in outcomes) != len(accepted):
        raise ValueError("保留资讯数量与筛选结果不一致")
    owner_id = (await session.execute(select(processing_runs.c.owner_id).where(
        processing_runs.c.id == run_id))).scalar_one()

    identities = {}
    observations = []
    kept = iter(accepted)
    for outcome in sorted(outcomes, key=lambda o: o.index):
        if kept_only and outcome.status != "kept":
            continue
        item = next(kept) if outcome.status == "kept" else originals[outcome.index]
        item_id = item_identity(item, owner_id)
        values = _news_values(item, item_id, owner_id, run_id, collected_at,
                              status=outcome.status, reason=outcome.reason,
                              tags=outcome.tags, summary=outcome.summary)
        _merge_identity(identities, item_id, values)
        observations.append(_observation_values(item, run_id, outcome.index + 1, item_id, outcome,
                                                status=outcome.status, reason=outcome.reason,
                                                tags=outcome.tags, summary=outcome.summary))
    if next(kept, None) is not None:
        raise ValueError("保留资讯数量与筛选结果不一致")
    await _upsert_news_items(session, identities)
    await _upsert_observations(session, observations)


async def finish_run(sessions, run_id, version, result, originals):
    async with sessions.begin() as session:
        await guard(session, run_id, version)
        collection = result.collection
        source_ids = {source.source_id for source in collection.source_results}
        if any(item.source not in source_ids for item in originals):
            raise ValueError("候选资讯缺少对应的来源结果")
        collected_at = now()
        claimed = await session.execute(update(processing_runs).where(
            processing_runs.c.id == run_id, processing_runs.c.collected_at.is_(None)).values(
                collected_at=collected_at,
                source_results=[source.model_dump(mode="json") for source in collection.source_results],
                # 来源覆盖由 source_results 的状态表示，错误详情只写 processing_errors。
                source_failures=[],
            ).returning(processing_runs.c.id))
        if claimed.scalar_one_or_none() is None:
            raise ExecutionLost("该批次已提交，禁止覆盖原结果")
        # 流式 pending 观察也必须落到最终状态，不能把正常排除项留在 pending。
        await save_collected_news(session, run_id, collected_at, collection.items, originals, result.outcomes)
        await session.execute(delete(collection_observations).where(
            collection_observations.c.run_id == run_id,
            collection_observations.c.filter_status == "pending"))
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status=result.status, finished_at=now(), summary=result.summary))
