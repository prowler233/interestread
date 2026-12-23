"""入库：仅通过筛选的资讯由批量写入器最终写入。

写入前校验 worker 执行权；正常排除的资讯保留观察结果，但不计为执行异常。
错误业务记录由 db/failures.py 保存，诊断详情交给 Trace。"""
from src.tasks.failures import business_record
from src.telemetry.tracing import trace_id

import hashlib
from datetime import datetime
from uuid import UUID

from sqlalchemy import case, cast, func, select, update, literal
from src.db.mysql import JSONDocument as JSONB, insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import ExecutionLost, guard, now
from src.news.storage import SOURCE_FIELDS, OBSERVATION_FIELDS, PRESERVED_DETAILS, source_details
from src.db.tables import (
    collection_category_relations, collection_observations,
    collection_source_observations, news_items, processing_runs, task_outbox,
    workflow_candidate_receipts,
)
from src.news.identity import item_identity
from src.news.identity import normalize_url


_PRESERVE_NONEMPTY = {"source_excerpt", "published_at"}
_CURRENT_RUN_FIELDS = {"filter_status", "filter_reason", "tags", "ai_summary",
                       "last_run_id", "normalized_url"}


def _content_hash(content: str) -> str | None:
    cleaned = " ".join(content.split())
    return hashlib.sha256(cleaned.encode("utf-8")).hexdigest() if cleaned else None


def _news_values(item, item_id, owner_id, run_id, stamp, *, status, reason, tags, summary):
    observed = item.observed_at or stamp
    return {
        "id": item_id, "owner_id": owner_id,
        **item.model_dump(exclude={"source", "url", "observed_at", "content", "search_query", "search_tags", *SOURCE_FIELDS}),
        "source_details": source_details(item),
        "url": str(item.url), "normalized_url": normalize_url(str(item.url)),
        "source_id": item.source,
        "filter_status": status, "filter_reason": reason,
        "tags": tags, "ai_summary": summary, "last_run_id": run_id,
        "first_seen_at": observed, "last_seen_at": observed,
        "purged_at": None,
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
    combined_tags = list(dict.fromkeys([*previous["tags"], *values["tags"]]))
    newer, older = (values, previous) if values["last_seen_at"] >= previous["last_seen_at"] else (previous, values)
    newer["source_details"] = {**{key: older["source_details"][key] for key in PRESERVED_DETAILS
                                 if older["source_details"].get(key)}, **newer["source_details"]}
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
    values["tags"] = combined_tags
    identities[item_id] = values


def _observation_values(item, run_id, position, item_id, outcome, *, status, reason, tags, summary):
    return {
        "run_id": run_id, "position": position, "news_item_id": item_id,
        "channel": item.channel, "source_id": item.source,
        "source_details": source_details(item, OBSERVATION_FIELDS),
        "observed_at": item.observed_at or now(),
        "content_hash": _content_hash(item.content),
        "filter_status": status, "filter_reason": reason, "tags": tags, "ai_summary": summary,
    }


async def _upsert_news_items(session: AsyncSession, identities) -> None:
    if not identities:
        return
    statement = pg_insert(news_items)
    updates = {}
    for column in news_items.columns:
        name = column.name
        if name in ("id", "owner_id", "first_seen_at", "last_seen_at"):
            continue
        incoming = statement.excluded[name]
        if name == "tags":
            incoming = _union_tags(column, incoming)
        if name == "source_details":
            preserved = func.jsonb_strip_nulls(func.jsonb_build_object(*[
                value for key in PRESERVED_DETAILS for value in
                (key, func.coalesce(func.nullif(incoming[key].astext, ""), column[key].astext))]))
            incoming = func.json_merge_patch(incoming, preserved)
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


def _union_tags(existing, incoming):
    values = func.jsonb_array_elements_text(existing.op("||")(incoming)).table_valued("tag").render_derived()
    return select(func.coalesce(func.jsonb_agg(func.distinct(values.c.tag)), cast(literal("[]"), JSONB))).select_from(values).scalar_subquery()


async def _upsert_observations(session: AsyncSession, observations) -> None:
    if not observations:
        return
    statement = pg_insert(collection_observations)
    updates = {
        column.name: statement.excluded[column.name]
        for column in collection_observations.columns
        if column.name not in ("run_id", "position")
    }
    updates["tags"] = _union_tags(collection_observations.c.tags, statement.excluded.tags)
    await session.execute(statement.on_conflict_do_update(
        index_elements=[collection_observations.c.run_id, collection_observations.c.position],
        set_=updates,
    ), observations)


async def _upsert_source_observations(session: AsyncSession, observations) -> None:
    if not observations:
        return
    statement = pg_insert(collection_source_observations)
    updates = {
        "channel": statement.excluded.channel,
        "title": func.coalesce(func.nullif(func.btrim(statement.excluded.title), ""),
                                collection_source_observations.c.title),
        "source_excerpt": func.coalesce(func.nullif(func.btrim(statement.excluded.source_excerpt), ""),
                                        collection_source_observations.c.source_excerpt),
        "observed_at": func.greatest(collection_source_observations.c.observed_at,
                                      statement.excluded.observed_at),
        "content_hash": func.coalesce(statement.excluded.content_hash,
                                       collection_source_observations.c.content_hash),
        "source_details": func.json_merge_patch(collection_source_observations.c.source_details,
                                                  statement.excluded.source_details),
    }
    await session.execute(statement.on_conflict_do_update(
        index_elements=[collection_source_observations.c.run_id,
                        collection_source_observations.c.news_item_id,
                        collection_source_observations.c.source_id],
        set_=updates,
    ), observations)


async def _upsert_category_relations(session: AsyncSession, relations) -> None:
    if not relations:
        return
    statement = pg_insert(collection_category_relations)
    await session.execute(statement.on_conflict_do_nothing(index_elements=[
        collection_category_relations.c.run_id,
        collection_category_relations.c.news_item_id,
        collection_category_relations.c.tag,
    ]), relations)


async def _upsert_candidate_receipts(session: AsyncSession, receipts) -> None:
    """Commit candidate-level proof alongside every business row in this transaction."""
    if not receipts:
        return
    statement = pg_insert(workflow_candidate_receipts)
    updates = {
        "news_item_id": statement.excluded.news_item_id,
        "source_id": statement.excluded.source_id,
        "content_hash": statement.excluded.content_hash,
        "committed_at": statement.excluded.committed_at,
    }
    await session.execute(statement.on_conflict_do_update(
        index_elements=[workflow_candidate_receipts.c.run_id,
                        workflow_candidate_receipts.c.candidate_signature],
        set_=updates,
    ), receipts)


async def save_kept_batch(session: AsyncSession, run_id: UUID, entries, *,
                          owner_id: UUID | None = None) -> None:
    """只写入通过筛选的资讯；观察以 run_id + news_item_id 幂等更新。

    position 仅作为本轮展示顺序。重试或采集顺序变化时，同一 run 的同一资讯复用
    原有观察行，不因位置变化插入错误记录或重复观察。
    """
    normalized = []
    for entry in entries:
        if len(entry) == 2:
            position, item = entry
            outcome = None
            signature = None
        elif len(entry) == 3:
            position, item, outcome = entry
            signature = None
        else:
            position, item, outcome, signature = entry
        normalized.append((int(position), item, outcome, signature))
    if not normalized:
        return
    if owner_id is None:
        owner_id = (await session.execute(select(processing_runs.c.owner_id).where(
            processing_runs.c.id == run_id))).scalar_one()
    existing_rows = (await session.execute(select(
        collection_observations.c.news_item_id,
        func.min(collection_observations.c.position).label("position"),
    ).where(collection_observations.c.run_id == run_id).group_by(
        collection_observations.c.news_item_id))).mappings().all()
    positions = {row["news_item_id"]: int(row["position"]) for row in existing_rows}
    max_position = int(await session.scalar(select(func.max(collection_observations.c.position)).where(
        collection_observations.c.run_id == run_id)) or 0)
    identities = {}
    observations = {}
    source_observations = {}
    category_relations = set()
    receipts = {}
    for _hint, item, outcome, signature in normalized:
        item_id = item_identity(item, owner_id)
        reason = getattr(outcome, "reason", "符合筛选规则") or "符合筛选规则"
        tags = list(getattr(outcome, "tags", []) or [])
        summary = getattr(outcome, "summary", None)
        values = _news_values(item, item_id, owner_id, run_id, now(), status="kept",
                              reason=reason, tags=tags, summary=summary)
        _merge_identity(identities, item_id, values)
        if item_id not in positions:
            max_position += 1
            positions[item_id] = max_position
        observation = _observation_values(
            item, run_id, positions[item_id], item_id, outcome,
            status="kept", reason=reason, tags=tags, summary=summary,
        )
        if item_id in observations:
            observation["tags"] = list(dict.fromkeys([*observations[item_id]["tags"], *observation["tags"]]))
        observations[item_id] = observation
        observation_key = (run_id, item_id, item.source)
        source_observations[observation_key] = {
            "run_id": run_id, "news_item_id": item_id, "source_id": item.source,
            "channel": item.channel, "title": item.title, "source_excerpt": item.source_excerpt,
            "observed_at": item.observed_at or now(),
            "content_hash": _content_hash(item.content),
            "source_details": source_details(item),
        }
        for tag in tags:
            category_relations.add((run_id, item_id, tag))
        if signature:
            receipts[signature] = {
                "run_id": run_id,
                "candidate_signature": signature,
                "news_item_id": item_id,
                "source_id": item.source,
                "content_hash": _content_hash(item.content),
                "committed_at": now(),
            }
    from src.news.content_cache import cache_bodies
    await cache_bodies([entry[1] for entry in normalized], owner_id)
    await _upsert_news_items(session, identities)
    await _upsert_observations(session, list(observations.values()))
    await _upsert_source_observations(session, list(source_observations.values()))
    await _upsert_category_relations(session, [
        {"run_id": run_id, "news_item_id": item_id, "tag": tag}
        for run_id, item_id, tag in sorted(category_relations, key=lambda row: (str(row[1]), row[2]))
    ])
    await _upsert_candidate_receipts(session, list(receipts.values()))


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
    source_observations = {}
    category_relations = set()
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
        if outcome.status == "kept":
            source_observations[(run_id, item_id, item.source)] = {
                "run_id": run_id, "news_item_id": item_id, "source_id": item.source,
                "channel": item.channel, "title": item.title,
                "source_excerpt": item.source_excerpt, "observed_at": item.observed_at or collected_at,
                "content_hash": _content_hash(item.content),
                "source_details": source_details(item),
            }
            category_relations.update((run_id, item_id, tag) for tag in outcome.tags)
    if next(kept, None) is not None:
        raise ValueError("保留资讯数量与筛选结果不一致")
    from src.news.content_cache import cache_bodies
    await cache_bodies(accepted, owner_id)
    await _upsert_news_items(session, identities)
    await _upsert_observations(session, observations)
    await _upsert_source_observations(session, list(source_observations.values()))
    await _upsert_category_relations(session, [
        {"run_id": relation_run, "news_item_id": item_id, "tag": tag}
        for relation_run, item_id, tag in sorted(category_relations,
                                                  key=lambda row: (str(row[1]), row[2]))
    ])


async def finish_streamed_run(sessions, run_id, version, result):
    """流式 Batch Writer 已提交全部入选资讯后，只提交任务最终元数据与报告摘要。"""
    async with sessions.begin() as session:
        await guard(session, run_id, version)
        await session.execute(update(task_outbox).where(task_outbox.c.run_id == run_id).values(workflow=None))
        collection = result.collection
        collected_at = now()
        claimed = await session.execute(update(processing_runs).where(
            processing_runs.c.id == run_id, processing_runs.c.collected_at.is_(None)).values(
                collected_at=collected_at,
                source_results=[source.model_dump(mode="json") for source in collection.source_results],
                source_failures=[],
            ).returning(processing_runs.c.id))
        if claimed.scalar_one_or_none() is None:
            raise ExecutionLost("该批次已提交，禁止覆盖原结果")
        await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
            status=result.status, finished_at=now(), summary=business_record(result.summary, trace_id(run_id))))
        from src.notifications.service import queue_terminal_notification
        await queue_terminal_notification(session, run_id)
