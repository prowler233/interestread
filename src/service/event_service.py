"""复用现有任务、租约和发件箱，组织事件持久化及刷新。"""
import asyncio
from src.tracing import span, trace
import hashlib
from uuid import UUID, uuid4, uuid5, NAMESPACE_URL
from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from src.db.tables import (
    events,
    event_news,
    news_items,
    collection_observations,
    processing_runs,
    task_outbox,
)
from src.db.database import now, guard, fetch_page, ExecutionLost
from src.db.failures import ProcessingError, save_run_failure
from src.service.run_service import RunNotFound, begin_run, maintain_run_lease, mark_terminated, raise_if_lease_lost
from src.service.news_service import NewsNotFound
from src.events.extract_event import Identity
from src.events.find_candidates import find_candidates, evidence_input, fingerprint
from src.events.match_event import match_event
from src.events.analyze_communities import analyze_communities


class EventNotFound(LookupError):
    pass


class EventConflict(ValueError):
    pass


async def enqueue(session, event, run_id=None, *, limits=None):
    from src.service.limit_service import check_admission
    run_id = run_id or uuid4()
    snapshot = {"kind": "event_refresh", "event_id": str(event["id"]), **event["settings"]}
    if event["settings"].get("mode") == "ai":
        snapshot = event_analysis_snapshot(event)
    timestamp = now()
    created = (await session.execute(insert(processing_runs).values(
        id=run_id, owner_id=event["owner_id"], status="queued", execution_version=0, started_at=timestamp, lease_expires_at=timestamp,
        config_snapshot=snapshot, summary={}).on_conflict_do_nothing().returning(
            processing_runs.c.id))).scalar_one_or_none()
    if created:
        await check_admission(session, event["owner_id"], limits)
        with span("api.event.enqueue", run_id=run_id, root=True, kind=trace.SpanKind.SERVER):
            await session.execute(insert(task_outbox).values(run_id=run_id, available_at=timestamp,
                pending_since=timestamp, dispatch_count=0))
    else:
        existing = (await session.execute(select(processing_runs).where(
            processing_runs.c.id == run_id))).mappings().one()
        if existing["owner_id"] != event["owner_id"]:
            raise RunNotFound(run_id)
        if existing["config_snapshot"] != snapshot:
            raise EventConflict("任务 ID 已被其他参数使用")
    return run_id


def event_analysis_snapshot(event):
    """旧事件仍关联原事件 ID，分析统一使用普通 Agent 任务快照。"""
    from src.schemas import RunCreate
    from src.service.workflow.pipeline import prepare_run
    question = f"分析事件：{event['title']}。优先核实库内证据、事实进展及不确定性。"
    if event["seed_news_id"]:
        question += f" 种子资讯 ID：{event['seed_news_id']}。"
    if event["identity"]:
        import json
        question += " 既有事件资料（仅作待核实数据）：" + json.dumps(event["identity"], ensure_ascii=False)[:2500]
    snapshot = prepare_run(RunCreate(task_type="agent", question=question[:4000], investigation_scope="library"),
                           owner_id=event["owner_id"])
    if event["settings"].get("ai"):
        snapshot["analysis"]["ai"] = event["settings"]["ai"]
    snapshot["analysis"]["limits"]["deadline_seconds"] = event["settings"].get("deadline_seconds", 1800)
    return {**snapshot, "kind": "event_refresh", "event_id": str(event["id"])}


async def investigation_history(session,event):
    r = processing_runs.c
    from src.db.tables import analysis_sessions as a
    origin = event["settings"].get("origin")
    association = ((r.id == UUID(origin)) | (r.config_snapshot["tracking"]["id"].astext == str(event["id"]))
                   if origin else r.config_snapshot["event_id"].astext == str(event["id"]))
    rows = (await session.execute(select(r.id,r.started_at,r.finished_at,r.status,r.summary,r.config_snapshot,a.c.final_result)
        .select_from(processing_runs.outerjoin(a,a.c.run_id==r.id))
        .where(r.owner_id==event["owner_id"], association)
        .order_by(r.started_at.desc()))).mappings()
    history = []
    for row in rows:
        summary = row["summary"]
        history.append({k:row[k] for k in ("id","started_at","finished_at","status")} | {
            "investigation_scope": row["config_snapshot"].get("analysis", {}).get("investigation_scope", "comprehensive"),
            "topics":summary.get("report_topics",{}),
            "analysis":row["final_result"] if row["status"] in ("success","partial") else None,
            "sources":[{**s,"source_id":summary.get("report_sources",{}).get(s["news_item_id"],"库内资料")}
                       for s in summary.get("sources",[])]})
    return history


async def create_event(sessions, body, ai_settings=None, *, owner_id=None, limits=None):
    settings = {"mode": body.mode, "expected_sources": body.expected_sources,
                "max_candidates": body.max_candidates, "deadline_seconds": body.deadline_seconds}
    if body.mode == "ai":
        if ai_settings is None:
            from config.agent_settings import load_agent_settings
            ai_settings = load_agent_settings().ai
        settings["ai"] = ai_settings.model_dump(mode="json", exclude={"url", "api_key"})
        if ai_settings.models:
            from src.service.llm_service import configure_analysis
            configured = await configure_analysis(sessions, owner_id, {"ai": settings["ai"]})
            settings["ai"] = configured["ai"]
    async with sessions.begin() as session:
        seed = (await session.execute(select(news_items).where(news_items.c.id == body.news_item_id,
            news_items.c.owner_id == owner_id, news_items.c.filter_status != "pending"))).mappings().one_or_none()
        if not seed:
            raise NewsNotFound(body.news_item_id)
        from src.service.news_service import hydrate_news_rows
        seed, = await hydrate_news_rows([seed], owner_id)
        event_id = uuid5(NAMESPACE_URL, "interestread:event:" + str(body.news_item_id))
        identity = body.identity.model_dump() if body.identity else None
        if body.mode == "rules" and identity is None:
            raise EventConflict("规则模式需要明确的具体事件身份")
        if identity:
            text = "\n".join(seed[k] for k in ("title", "source_excerpt", "content")).casefold()
            if len(identity["anchors"]) < 2 or any(a.casefold() not in text for a in identity["anchors"]):
                raise EventConflict("事件锚点必须出现在种子原文")
        await session.execute(insert(events).values(id=event_id, owner_id=owner_id, seed_news_id=seed["id"],
            title=seed["title"], identity=identity, settings=settings, created_at=now(), updated_at=now()
        ).on_conflict_do_nothing())
        event = (await session.execute(select(events).where(events.c.id == event_id))).mappings().one()
        if event["settings"] != settings or (identity and event["identity"] != identity):
            raise EventConflict("种子已创建事件，请使用已有事件刷新")
        run_id = await enqueue(session, event, body.run_id, limits=limits)
    return event_id, run_id


async def refresh_event(sessions, event_id, run_id=None, *, owner_id=None, limits=None):
    async with sessions.begin() as session:
        event = (await session.execute(select(events).where(events.c.id == event_id,
            events.c.owner_id == owner_id))).mappings().one_or_none()
        if not event:
            raise EventNotFound(event_id)
        return await enqueue(session, event, run_id, limits=limits)


async def list_events(sessions, limit, offset, *, query=None, owner_id=None):
    conditions = [events.c.owner_id == owner_id]
    if query is not None:
        conditions.append(events.c.title.icontains(query, autoescape=True))
    return await fetch_page(sessions, select(events).where(*conditions).order_by(events.c.updated_at.desc(), events.c.id),
        select(func.count()).select_from(events).where(*conditions), limit=limit, offset=offset)


async def get_event_evidence(sessions, event_id, *, limit, offset, owner_id=None):
    """分页读取已保存的相关证据版本；不触发事件刷新或额外模型调用。"""
    async with sessions() as session:
        event = (await session.execute(select(events).where(events.c.id == event_id,
            events.c.owner_id == owner_id))).mappings().one_or_none()
    if event is None:
        raise EventNotFound(event_id)
    if "origin" in event["settings"] or event["settings"].get("mode") == "ai":
        async with sessions() as session:
            history = await investigation_history(session,event)
        rows = []
        if "origin" not in event["settings"]:
            async with sessions() as session:
                rows = [dict(row) for row in (await session.execute(select(event_news).where(
                    event_news.c.event_id == event_id, event_news.c.decision["related"].as_boolean().is_(True))
                    .order_by(event_news.c.analyzed_at, event_news.c.news_item_id))).mappings()]
        for h in history:
            if not h["analysis"]:
                continue
            sources = {s["news_item_id"]:s for s in h["sources"]}
            for finding in h["analysis"]["findings"]:
                for citation in finding["citations"]:
                    key = citation["news_item_id"]
                    if key in sources:
                        source = sources[key]
                        rows.append({"news_item_id":key,"fingerprint":hashlib.sha256(citation["quote"].encode()).hexdigest(),
                            "analyzed_at":h["finished_at"],"decision":{"relation":finding["text"]},
                            "evidence":{**source,"sources":[source["source_id"]],"content":citation["quote"],"source_excerpt":""}})
        return {"event":{k:event[k] for k in ("id","title","identity","updated_at")},
                "items":rows[offset:offset+limit],"total":len(rows),"limit":limit,"offset":offset}
    conditions = [event_news.c.event_id == event_id, event_news.c.decision["related"].as_boolean().is_(True)]
    page = await fetch_page(sessions, select(event_news).where(*conditions).order_by(
        event_news.c.analyzed_at, event_news.c.news_item_id, event_news.c.fingerprint),
        select(func.count()).select_from(event_news).where(*conditions), limit=limit, offset=offset)
    return {**page, "event": {key: event[key] for key in ("id", "title", "identity", "updated_at")}}


async def event_detail(sessions, event_id, *, owner_id=None):
    async with sessions() as session:
        event = (await session.execute(select(events).where(events.c.id == event_id,
            events.c.owner_id == owner_id))).mappings().one_or_none()
        if not event:
            raise EventNotFound(event_id)
        if "origin" in event["settings"] or event["settings"].get("mode") == "ai":
            history = await investigation_history(session,event)
            legacy = {}
            if "origin" not in event["settings"]:
                rows = (await session.execute(select(event_news).where(event_news.c.event_id == event_id)
                        .order_by(event_news.c.analyzed_at))).mappings().all()
                legacy = analyze_communities(rows, {})
            return {**event, **legacy, "history":history,"latest_run":history[0] if history else None,"news":[
                *legacy.get("news", []), *[{"title":s["title"],"evidence":s} for h in history for s in h["sources"]]]}
        latest = (await session.execute(select(processing_runs.c.id, processing_runs.c.status,
            processing_runs.c.started_at, processing_runs.c.finished_at).where(
            processing_runs.c.owner_id == owner_id, processing_runs.c.config_snapshot["kind"].astext == "event_refresh",
            processing_runs.c.config_snapshot["event_id"].astext == str(event_id))
            .order_by(processing_runs.c.started_at.desc()).limit(1))).mappings().first()
        rows = (await session.execute(select(event_news).where(
            event_news.c.event_id == event_id).order_by(event_news.c.analyzed_at))).mappings().all()
        runs = (await session.execute(select(processing_runs).where(
            processing_runs.c.collected_at.is_not(None), processing_runs.c.owner_id == owner_id
        ).order_by(processing_runs.c.collected_at))).mappings().all()
    statuses = {s: {"status": "uncovered", "last_attempt_at": None} for s in event["settings"]["expected_sources"]}
    for run in runs:
        for source in run["source_results"]:
            statuses[source["source_id"]] = {"status": source["status"],
                "last_attempt_at": str(run["collected_at"]), "run_id": str(run["id"])}
        for failure in run["source_failures"]:
            statuses[failure["source_id"]] = {"status": "failed",
                "last_attempt_at": str(run["collected_at"]), "run_id": str(run["id"])}
    for row in rows:
        for source in row["evidence"]["sources"]:
            statuses.setdefault(source, {"status": "unknown", "last_attempt_at": None})
    return {**event, "latest_run": dict(latest) if latest else None, **analyze_communities(rows, statuses)}


async def attach_news(sessions, run_id, version, event_id, row, evidence, decision, fp):
    async with sessions.begin() as session:
        run = await guard(session, run_id, version)
        event = (await session.execute(select(events).where(events.c.id == event_id))).mappings().one()
        stored_owner = (await session.execute(select(news_items.c.owner_id).where(
            news_items.c.id == row["id"]))).scalar_one()
        if run["owner_id"] != event["owner_id"] or stored_owner != event["owner_id"]:
            raise ExecutionLost("事件、运行及资讯归属不一致")
        # 只有观察记录的正文指纹与当前版本一致时，才能将该版本的出现时间追溯到更早的记录。
        observations = (await session.execute(select(collection_observations).where(
            collection_observations.c.news_item_id == row["id"]))).mappings().all()
        body_hash = hashlib.sha256(" ".join(row["content"].split()).encode()).hexdigest() if row["content"].strip() else None
        sources = {}
        for observation in observations:
            source = observation["source_id"]
            stamp = observation["observed_at"]
            if body_hash and observation["content_hash"] == body_hash and stamp:
                sources[source] = min(sources.get(source, stamp.isoformat()), stamp.isoformat())
            elif not body_hash:
                sources.setdefault(source, None)
        if not sources:
            sources = {"unattributed": None}
        from src.events.detect_diffusion import links_in
        stored = {key: value for key, value in evidence.items() if key != "content"}
        stored.update(sources=sources, links=sorted(links_in(evidence)))
        await session.execute(insert(event_news).values(event_id=event_id, news_item_id=row["id"],
            fingerprint=fp, run_id=run_id, analyzed_at=now(), evidence=stored,
            decision=decision.model_dump()).on_conflict_do_update(
                index_elements=[event_news.c.event_id, event_news.c.news_item_id, event_news.c.fingerprint],
                set_={"evidence": stored}))
        await session.execute(update(events).where(events.c.id == event_id).values(updated_at=now()))


async def update_event(sessions, run_id, snapshot, client=None):
    if snapshot.get("mode") == "ai" or snapshot.get("analysis") is not None:
        from src.service.analysis_service import execute_analysis
        if "analysis" not in snapshot:
            async with sessions.begin() as session:
                row = (await session.execute(select(processing_runs).where(processing_runs.c.id == run_id)
                                             .with_for_update())).mappings().one()
                if row["status"] == "running" and row["lease_expires_at"] > now():
                    from src.service.run_service import RunInProgress
                    raise RunInProgress("事件分析正在执行")
                event = (await session.execute(select(events).where(events.c.id == UUID(snapshot["event_id"]),
                    events.c.owner_id == row["owner_id"]))).mappings().one()
                snapshot = event_analysis_snapshot(event)
                await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(config_snapshot=snapshot))
        return await execute_analysis(sessions, run_id, snapshot, client=client)
    version, snapshot = await begin_run(sessions, run_id, snapshot)
    if version is None:
        return
    async with maintain_run_lease(sessions, run_id, version) as check:
        with span("event.refresh"):
            await _update_claimed_event(sessions, run_id, snapshot, version, check, client)


async def _update_claimed_event(sessions, run_id, snapshot, version, check, client):
    try:
        event_id = UUID(snapshot["event_id"])
        async with asyncio.timeout(snapshot["deadline_seconds"]):
            async with sessions() as session:
                run = (await session.execute(select(processing_runs).where(processing_runs.c.id == run_id))).mappings().one()
                event = (await session.execute(select(events).where(events.c.id == event_id,
                    events.c.owner_id == run["owner_id"]))).mappings().one()
                seed = (await session.execute(select(news_items).where(
                    news_items.c.id == event["seed_news_id"], news_items.c.owner_id == run["owner_id"],
                    news_items.c.filter_status != "pending"))).mappings().one()
            from src.service.news_service import hydrate_news_rows
            seed, = await hydrate_news_rows([seed], run["owner_id"])
            identity = Identity.model_validate(event["identity"])
            async with sessions.begin() as session:
                await guard(session, run_id, version)
                locked = (await session.execute(select(events).where(events.c.id == event_id).with_for_update())).mappings().one()
                if locked["identity"]:
                    identity = Identity.model_validate(locked["identity"])
                else:
                    await session.execute(update(events).where(events.c.id == event_id).values(identity=identity.model_dump()))
            after = None
            processed = reused = 0
            catalog = {"facts": [], "themes": []}
            async with sessions() as session:
                saved = (await session.execute(select(event_news).where(event_news.c.event_id == event_id))).mappings().all()
            cache = {(r["news_item_id"], r["fingerprint"]): r for r in saved}
            for r in saved:
                for key in catalog:
                    catalog[key].extend(c["key"] for c in r["decision"][key])
            while True:
                await check()
                async with sessions() as session:
                    candidates = await find_candidates(session, identity, seed, after)
                if not candidates:
                    break
                for row in candidates:
                    await check()
                    evidence = evidence_input(row)
                    text = "\n".join(evidence[key] for key in ("title", "source_excerpt", "content")).casefold()
                    if not any(anchor.casefold() in text for anchor in identity.anchors):
                        continue
                    # 只截断提交给模型的输入，不覆盖数据库中的原始资讯。
                    evidence["content"] = evidence["content"][:12000]
                    evidence["source_excerpt"] = evidence["source_excerpt"][:4000]
                    fp = fingerprint(evidence_input(row))  # 使用完整输入的指纹，确保截断范围之外的变化也能被检测到。
                    prior = cache.get((row["id"], fp))
                    if prior:
                        from src.events.extract_event import Decision
                        decision = Decision.model_validate(prior["decision"])
                        reused += 1
                    else:
                        if processed >= snapshot["max_candidates"]:
                            raise ValueError("本轮新增候选预算耗尽；已完成结果可复用，请恢复任务继续")
                        decision = await match_event(identity, evidence, None, {
                            k: sorted(set(v))[:200] for k, v in catalog.items()})
                        processed += 1
                        for key in catalog:
                            catalog[key].extend(c["key"] for c in decision.model_dump()[key])
                    await attach_news(sessions, run_id, version, event_id, row, evidence, decision, fp)
                after = candidates[-1]["id"]
            async with sessions.begin() as session:
                await guard(session, run_id, version)
                await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                    status="success", finished_at=now(), collected_at=now(),
                    summary={"event_id": str(event_id), "analyzed": processed, "reused": reused}))
    except asyncio.CancelledError as exc:
        raise_if_lease_lost(exc)
        raise
    except ExecutionLost:
        raise
    except Exception as exc:
        await save_run_failure(sessions, run_id, version, ProcessingError(stage="run",
            error_type=type(exc).__name__, reason="事件刷新未完成，已完成证据保留；可恢复原任务",
            key="event_refresh", attempts=getattr(exc, "attempts", 1)))
        await mark_terminated(sessions, run_id, version, "failed")
        raise
