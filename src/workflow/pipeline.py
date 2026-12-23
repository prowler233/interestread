"""资讯提取服务。串起采集、来源响应解析、关键词相关性筛选、汇总和最终提交。

负责领取和续期执行权，遇到中断整轮的异常时标注阶段并上报。"""
import asyncio
import json
from src.telemetry.tracing import log_event, log_exception_once, span
import logging
from collections import Counter
from contextlib import AsyncExitStack
from math import ceil
from time import perf_counter
from datetime import datetime
from uuid import uuid4

from sqlalchemy import select
from src.db.mysql import async_sessionmaker, create_async_engine
from yaml import YAMLError

from src.db.settings import DatabaseSettings
from src.sources.settings import CrawlSettings
from src.workflow.settings import FilterSettings, topics_task_name
from src.sources.collect import CollectionCoordinator, collect_result
from src.db.database import ExecutionLost
from src.news.batch_writer import NewsBatchWriter, PendingWriteError
from src.tasks.failures import ProcessingError, RunFailureRecorder, SOURCE_FAILURE_STAGES
from src.workflow.filter import (
    KeywordFilter, load_filter_settings, search_query_tags,
)
from src.tasks.snapshots import restore_settings, snapshot_settings
from src.contracts.schemas import PipelineResult
from src.tasks.runs import (begin_run, get_run_execution, get_run_record, maintain_run_lease,
                                     load_run, mark_terminated, raise_if_lease_lost, require_run, submit_run)
from src.sources.catalog import authorized_crawl
from src.accounts.auth import resolve_preferences
from src.sources.feeds import directory, merge_directory
from src.devices.service import local_execution
from src.workflow.scheduling import InflightTracker, PollingController
from src.workflow.stage import current_stage, WorkflowStage

logger = logging.getLogger(__name__)


class RunStorageError(RuntimeError):
    pass


def select_news_mode(task_type, *, from_default=False):
    if task_type not in ("workflow", "agent"):
        raise ValueError("未知的任务类型")
    return {"task_type": task_type, "resolved_mode": task_type,
            "mode_reason": "使用应用缺省执行方式" if from_default else "用户指定执行方式"}


def require_workflow_mode(snapshot):
    execution = snapshot.get("execution", {})
    mode = execution.get("task_type", "workflow")
    resolved = execution.get("resolved_mode", "workflow")
    if mode == "agent" or resolved == "agent":
        raise ValueError("Agent 任务必须交由分析执行器处理")
    if mode != "workflow" or resolved != "workflow":
        raise ValueError("已保存的资讯查找模式无效")


def collection_limits(crawl, settings, max_items):
    """按小标题和任务总量分配收录配额，不限制来源或关键词收录数。"""
    if not max_items:
        return {}
    groups = len(settings.keyword.groups())
    tag_limit = (max(1, ceil(max_items / groups), ceil(max_items * crawl.per_source_share))
                 if groups else None)
    return {"tag_limit": tag_limit}


class InvalidRunSettings(ValueError):
    """对外可显示的任务创建错误。"""


def prepare_run(body, preferences=None, *, owner_id=None, personal=None):
    """个人字段按请求 > 用户表 > 中性初值合并；系统策略独立读取服务端配置。"""
    keyword_fields = set(body.keyword.model_fields_set) if body.keyword is not None else set()
    explicit_sources = body.source_ids is not None
    raw_preferences = preferences.model_dump(exclude_none=True) if hasattr(preferences, "model_dump") else (preferences or {})
    preferences = resolve_preferences(preferences).model_dump(exclude_none=True)
    from_default = body.task_type is None
    task_type = preferences["default_task_type"] if from_default else body.task_type
    if task_type == "agent" and not body.question:
        raise InvalidRunSettings("当前使用 Agent 模式，请填写调查问题，或显式选择 Workflow。")
    if task_type == "workflow" and body.question:
        raise InvalidRunSettings("当前使用 Workflow 模式，请移除调查问题，或显式选择 Agent。")
    # 补齐默认模式后重新校验模式所需参数，避免缺少 question 时偷偷切换流程。
    body = type(body).model_validate({**body.model_dump(), "task_type": task_type})
    selection = select_news_mode(task_type, from_default=from_default)
    if from_default and raw_preferences.get("default_task_type"):
        selection["mode_reason"] = "使用个人默认执行方式"
    if selection["resolved_mode"] == "agent":
        from src.analysis.settings import load_agent_snapshot
        analysis = load_agent_snapshot(body.question)
        analysis["tool_result_protocol"] = "direct_v1"
        from src.analysis.scope import apply_scope
        apply_scope(analysis, body.investigation_scope or "comprehensive")
        if analysis.get("phase_prompts"):
            analysis["phase_prompts"]["synthesis"] = analysis["phase_prompts"]["synthesis"].replace(
                "final={summary,", "final={title,headings,summary,") + (
                "\n填写纯文本报告标题 title。headings 按 finding_indices 顺序逐项填写 topic 主题和 subtitle 小标题，"
                "同一主题使用相同名称。没有发现时填空列表。禁止生成 HTML。")
            analysis["phase_prompts"]["executing"] += (
                "\n工具结果直接交付标题、来源摘要和已取得的正文片段，由你判断相关性并筛选。"
                "已有标题或摘要足以支持明确事实时可以引用，核实更深细节时按需读取正文。"
                + ("仅资讯库模式缺失内容写入限制，不联网补取。"
                   if analysis["investigation_scope"] == "library" else "信息不足时自主选择后续工具，避免重复获取相同资料。"))
        if analysis.get("collection") is not None:
            from src.tasks.snapshots import restore_crawl_settings
            frozen = restore_crawl_settings(analysis["collection"], CrawlSettings.model_construct())
            analysis["collection"] = authorized_crawl(merge_directory(frozen, personal), owner_id).model_dump(
                mode="json", exclude={"newsnow": {"headers"}})
        return {"execution": selection, "analysis": analysis}
    if body.keyword is not None and body.keyword.topics and task_type == "workflow":
        personal_keyword = preferences.get("keyword") or {}
        updates = {}
        if "exclude" not in keyword_fields and "exclude" in personal_keyword:
            updates["exclude"] = personal_keyword["exclude"]
        if updates:
            body = body.model_copy(update={"keyword": body.keyword.model_copy(update=updates)})
    effective = {**body.model_dump(), **{
        field: preferences[field] for field in ("source_ids", "keyword")
        if getattr(body, field) is None and (owner_id is not None or field == "keyword")}}
    if owner_id is not None and not effective["source_ids"]:
        raise InvalidRunSettings("请先在个人设置或本次请求中选择至少一个可用的 Workflow 来源。")
    body = type(body).model_validate(effective)
    crawl = authorized_crawl(merge_directory(CrawlSettings.load(), personal), owner_id)
    if body.source_ids is not None:
        selected = set(body.source_ids)
        allowed = {s.id for s in crawl.iter_sources() if s.enabled}
        if selected - allowed:
            if explicit_sources:
                raise InvalidRunSettings("Workflow 来源包含不存在、未启用或未授权的条目，请重新选择可用来源。")
            # 未显式指定来源时沿用个人设置；其中暂时不可用的来源跳过，不影响其余可用来源。
            selected &= allowed
        if not selected:
            raise InvalidRunSettings("请先在个人设置或本次请求中选择至少一个可用的 Workflow 来源。")
        def select_sources(sources):
            return [s.model_copy(update={"enabled": s.enabled and s.id in selected}) for s in sources]
        crawl = crawl.model_copy(update={
            "newsnow": crawl.newsnow.model_copy(update={"sources": select_sources(crawl.newsnow.sources)}),
            "RAJ": crawl.RAJ.model_copy(update={"feeds": select_sources(crawl.RAJ.feeds)}),
            "platforms": crawl.platforms.model_copy(update={"sources": select_sources(crawl.platforms.sources)})})
    updates = {}
    if body.keyword is not None:
        updates["keyword"] = body.keyword
    if "keyword" in updates:
        updates["keyword"] = updates["keyword"].model_dump()
    settings = load_filter_settings(overrides=updates)
    if settings.keyword.topics and settings.keyword.name == "Workflow":
        settings = settings.model_copy(update={
            "keyword": settings.keyword.model_copy(update={"name": topics_task_name(settings.keyword)})
        })
    if owner_id is not None and not settings.keyword.groups() and any(
            s.enabled and s.adapter == "platforms" and s.needs_query for s in crawl.iter_sources()):
        raise InvalidRunSettings("已选择 OpenCLI 搜索，请先在个人设置填写包含关键词。")
    if not any(source.enabled for source in crawl.iter_sources()):
        message = ("请先在个人设置或本次请求中选择至少一个可用的 Workflow 来源。"
                   if owner_id is not None else "系统任务没有可用的 Workflow 来源，请检查服务端来源配置。")
        raise InvalidRunSettings(message)
    snapshot = snapshot_settings(crawl, settings)
    snapshot["execution"] = selection
    snapshot["max_items"] = body.max_items
    return snapshot


async def schedule_extraction(sessions, body, *, owner_id=None, limits=None):
    if body.run_id is not None:
        existing = await get_run_record(sessions, body.run_id, owner_id=owner_id)
        if existing is not None:
            return existing
    try:
        if owner_id is None:
            snapshot = await asyncio.to_thread(prepare_run, body)
        else:
            from src.accounts.auth import get_preferences
            preferences = await get_preferences(sessions, owner_id)
            snapshot = await asyncio.to_thread(prepare_run, body, preferences, owner_id=owner_id,
                                               personal=await directory(sessions, owner_id))
        if snapshot.get("analysis") is not None:
            from src.analysis.providers import configure_analysis
            snapshot["analysis"] = await configure_analysis(sessions, owner_id, snapshot["analysis"],
                provider=body.analysis_provider, model=body.analysis_model)
            if snapshot["analysis"].get("investigation_scope") == "library":
                snapshot["analysis"].update(collection=None, provider_search=None, content_fetch=None)
    except InvalidRunSettings:
        raise
    except (ValueError, OSError, YAMLError) as exc:
        from src.accounts.credentials import CredentialUnavailable
        if isinstance(exc, CredentialUnavailable):
            raise InvalidRunSettings(str(exc)) from None
        raise InvalidRunSettings("任务配置无效，请检查服务器模型目录、来源和个人凭据。") from None
    if body.selected_news_ids:
        from src.analysis.references import selected_news
        from src.news.library import NewsNotFound
        try:
            snapshot["analysis"]["selected_news"] = await selected_news(
                sessions, body.selected_news_ids, owner_id=owner_id)
        except NewsNotFound:
            raise InvalidRunSettings("选中的资讯已删除或不可访问，请重新选择。") from None
    from src.reports.overview import version
    snapshot["report_version"] = version(snapshot)
    run_id = await submit_run(sessions, snapshot, body.run_id, owner_id=owner_id, limits=limits)
    return await require_run(sessions, run_id, owner_id=owner_id)


async def run_pipeline(crawl_settings=None, filter_settings=None, *, run_id=None,
                       session_factory=None, prepared_snapshot=None, staged=False):
    engine = None
    if session_factory is None:
        engine = create_async_engine(DatabaseSettings().sqlalchemy_url(), hide_parameters=True)
        session_factory = async_sessionmaker(engine)
    run_id = run_id or uuid4()
    version = None
    cleanup = AsyncExitStack()
    if engine is not None:
        cleanup.push_async_callback(engine.dispose)
    failures = None
    stage = "run"
    run_started = perf_counter()

    try:
        crawl = crawl_settings or CrawlSettings.load()
        if prepared_snapshot is None:
            settings = filter_settings or load_filter_settings()
        else:
            # worker 仅使用已保存的业务快照，不读取当前筛选文件。
            settings = FilterSettings()
        snapshot = prepared_snapshot
        if snapshot is None:
            snapshot = snapshot_settings(crawl, settings)
            snapshot["execution"] = select_news_mode("workflow")
        require_workflow_mode(snapshot)
        version, snapshot = await begin_run(session_factory, run_id, snapshot)
        if version is None:
            return await load_run(session_factory, run_id)
        failures = RunFailureRecorder(session_factory, run_id, version)
        check_active = await cleanup.enter_async_context(
            maintain_run_lease(session_factory, run_id, version)
        )
        require_workflow_mode(snapshot)
        crawl, settings = restore_settings(snapshot, crawl, settings)
        execution = await get_run_execution(session_factory, run_id)
        owner_id = execution["owner_id"]
        if owner_id is None:
            raise InvalidRunSettings("Workflow 需要登录账户并使用本机 Local Worker")
        from src.sources.catalog import executable_crawl
        # 已下发来源失去登录态后仍需结算已返回的设备错误；新设备请求另行校验可用性。
        current = merge_directory(CrawlSettings.load(), await directory(session_factory, owner_id),
                                  include_unavailable_devices=True)
        crawl = executable_crawl(snapshot["crawl"], current, owner_id)
        if not any(s.enabled for s in crawl.iter_sources()):
            raise InvalidRunSettings("已选来源均不可用，请重新选择")
        max_items = snapshot.get("max_items")
        if max_items is not None and (type(max_items) is not int or not 1 <= max_items <= 5000):
            raise InvalidRunSettings("任务快照的最大采集数量无效")
        stage = "filter"
        if staged:
            turn = await WorkflowStage.load(session_factory, run_id, version, crawl.local_fetch_window)
            cleanup.callback(current_stage.reset, current_stage.set(turn))
        try:
            with span("workflow.collect_filter"), local_execution(session_factory, run_id, version, "workflow"):
                return await _run_streaming_workflow(
                    session_factory=session_factory, run_id=run_id, version=version,
                    crawl=crawl, settings=settings, owner_id=owner_id, snapshot=snapshot,
                    failures=failures, check_active=check_active, max_items=max_items,
                    cleanup=cleanup,
                )
        except PendingWriteError:
            stage = "store"
            raise
    except asyncio.CancelledError as exc:
        raise_if_lease_lost(exc)
        if version is not None:
            try:
                log_event(logger, logging.INFO, "workflow_cancelled", run_id=run_id)
                await mark_terminated(session_factory, run_id, version, "cancelled")
            except Exception:
                log_event(logger, logging.WARNING, "cancel_or_lease_lost", run_id=run_id)
        raise
    except ExecutionLost:
        raise
    except Exception as exc:
        # TaskGroup 会包装执行权异常；取消/失权是控制信号，不能误报业务失败。
        if isinstance(exc, ExceptionGroup) and exc.subgroup(ExecutionLost) is not None:
            raise ExecutionLost("批次已取消或执行权已失效") from None
        if isinstance(exc, ExceptionGroup) and exc.subgroup(PendingWriteError) is not None:
            stage = "store"
        elif isinstance(exc, PendingWriteError):
            stage = "store"
        if version is not None:
            try:
                cause = exc.__cause__ if isinstance(exc, RunStorageError) and exc.__cause__ else exc
                while isinstance(cause, ExceptionGroup) and cause.exceptions:
                    cause = cause.exceptions[0]
                if isinstance(cause, PendingWriteError) and cause.__cause__ is not None:
                    cause = cause.__cause__
                sqlstate = getattr(getattr(cause, "orig", None), "sqlstate", None)
                reason = f"本轮在 {stage} 阶段未完成，错误类型 {type(cause).__name__}"
                if sqlstate:
                    reason += f"，SQLSTATE {sqlstate}"
                await failures.report(ProcessingError(stage=stage, error_type=type(cause).__name__, reason=reason))
                await mark_terminated(session_factory, run_id, version, "failed")
            except Exception:
                log_event(logger, logging.ERROR, "run_failure_not_saved", run_id=run_id,
                          stage=stage, error_type=type(exc).__name__)
            log_exception_once(
                logger, "workflow_run_failed", exc, run_id=run_id, stage=stage,
                request_target=f"run:{run_id}",
                duration_ms=round((perf_counter() - run_started) * 1000, 3),
                retry_count=0, context={"component": "workflow"},
            )
        raise
    finally:
        await cleanup.aclose()


async def _run_streaming_workflow(*, session_factory, run_id, version, crawl, settings,
                                  owner_id, snapshot, failures, check_active, max_items,
                                  cleanup):
    """用户 Workflow：采集→URL 处理→筛选→仅入选项进入 BatchWriter 的流式流水线。"""
    from src.db.tables import (collection_observations, news_items,
                               workflow_candidate_receipts)
    from src.workflow.filter import FilterOutcome, build_search_queries, filter_items
    from src.news.models import NewsItem
    from src.news.identity import normalize_url
    from src.sources.page_fetch import validate_public_url
    from src.news.identity import item_identity
    from src.news.persistence import finish_streamed_run
    from src.news.library import load_kept_news
    from src.workflow.redis_streams import WorkflowStreams, candidate_signature

    started = perf_counter()
    topics_mode = bool(settings.keyword.topics)
    waiting_for_screen = {}
    screen_lock = asyncio.Lock()
    candidate_admission_lock = asyncio.Lock()
    candidate_signatures = set()
    outcomes = []
    next_index = 0
    seen_urls = set()
    enrich_failed = 0
    timing = {"filter_concurrency": 1, "filter_batches": 0}
    collection_done_at = None

    progress = {"collected": 0, "resolved": 0, "missing": 0, "failed_sources": 0,
                "duplicate_urls": 0, "queued_candidates": 0, "phase": "collect",
                "sources_done": 0, "sources_total": sum(s.enabled for s in crawl.iter_sources())}

    turn = current_stage.get()
    saved = turn.state if turn else {}
    inflight = InflightTracker(max_items)
    polling = (PollingController(
        settings, max_items, (saved or {}).get("polling"),
        page_size=getattr(crawl, "keyword_page_size", None), run_id=str(run_id),
    ) if topics_mode and max_items is not None else None)
    if polling is not None and polling.enabled:
        limits = {"tag_limits": polling.tag_limits}
    else:
        limits = collection_limits(crawl, settings, max_items)
    coordinator = CollectionCoordinator(max_items, final_filter=bool(max_items), **limits)
    if saved:
        failures.started_at = datetime.fromisoformat(saved["started"])
        timing.update(saved["timing"])
        outcomes.extend(FilterOutcome.model_validate(o) for o in saved["outcomes"])
        seen_urls.update(saved["seen"])
        candidate_signatures.update(saved.get("candidate_signatures", ()))
        next_index = saved["next_index"]
        enrich_failed = saved["enrich_failed"]
        progress.update(saved["progress"], phase="collect")
        for stale in ("window_limit", "window_pending"):
            progress.pop(stale, None)
        from src.db.database import now
        parked = datetime.fromisoformat(saved["parked_at"])
        elapsed = max(0, (now() - parked).total_seconds())
        with span("workflow.handoff_wait", run_id=run_id, start_time=int(parked.timestamp() * 1e9)) as wait:
            wait.set_attribute("workflow.outstanding", len(turn.prior))
        timing["handoff_wait_seconds"] = timing.get("handoff_wait_seconds", 0) + elapsed
    timing["stages"] = timing.get("stages", 0) + 1
    async with session_factory() as session:
        existing = (await session.execute(select(
            news_items.c.id, news_items.c.normalized_url, collection_observations.c.source_id,
            collection_observations.c.tags).join(collection_observations, collection_observations.c.news_item_id == news_items.c.id)
            .where(collection_observations.c.run_id == run_id, collection_observations.c.filter_status == "kept",
                   news_items.c.owner_id == owner_id))).all()
    streams = await WorkflowStreams.connect(run_id, version)
    cleanup.push_async_callback(streams.close)
    title_quotas = polling.tag_limits if polling is not None and polling.enabled else {}
    await streams.initialize(max_items, title_quotas,
                             resuming=version > 1 or bool(turn and saved))
    if streams.recovery_class == "critical_loss":
        # No previous page cursor or local dedupe/outcome snapshot is trustworthy after
        # losing Redis business state. Re-read from the first page; retain only the
        # device handoff IDs already held by WorkflowStage.prior.
        if turn:
            turn.state = {}
            turn.collection = {}
            turn.search = {}
        saved = {}
        outcomes.clear()
        seen_urls.clear()
        candidate_signatures.clear()
        next_index = 0
        enrich_failed = 0
        progress.update(collected=0, resolved=0, missing=0, duplicate_urls=0,
                        queued_candidates=0, pending_filter=0, pending_store=0,
                        failed_sources=0, sources_done=0, phase="collect")
        failures.started_at = datetime.now().astimezone()
        if topics_mode and max_items is not None:
            polling = PollingController(settings, max_items, None,
                page_size=getattr(crawl, "keyword_page_size", None), run_id=str(run_id))
        await failures.report(ProcessingError(stage="recovery", error_type="RedisCriticalStateLoss",
            reason="Redis 关键业务状态丢失；已从数据库已提交数据重建配额并从首个分页重新采集，未提交候选可能无法无损恢复"))
    if polling is not None and polling.enabled:
        polling_checkpoint = await streams.polling_state()
        if polling_checkpoint and isinstance(polling_checkpoint.get("sources"), dict):
            polling.state = polling_checkpoint
    committed_relations = {}
    for row in existing:
        committed_relations.setdefault(str(row.id), set()).update(row.tags or [])
    await streams.seed_committed({identity: sorted(tags)
                                  for identity, tags in committed_relations.items()})
    redis_meta = await streams.redis.hgetall(streams.meta)
    progress["collected"] = int(redis_meta.get("collected", progress["collected"]))
    progress["queued_candidates"] = await streams.redis.hlen(streams.urls)
    progress["duplicate_urls"] = int(redis_meta.get("duplicate_urls", progress["duplicate_urls"]))
    progress["resolved"] = int(redis_meta.get("filtered", progress["resolved"]))
    durable_candidates = await streams.all_candidates()
    async with session_factory() as session:
        committed_signatures = set((await session.execute(select(
            workflow_candidate_receipts.c.candidate_signature,
        ).where(workflow_candidate_receipts.c.run_id == run_id))).scalars().all())
    unproven_replays = 0
    for record in durable_candidates:
        if record.get("state") == "stored" and record["signature"] not in committed_signatures:
            message_id = await streams.demote_unproven_stored(record["signature"])
            if message_id is not None:
                record["state"] = "pending_store"
                record["stream2_id"] = message_id
                unproven_replays += 1
        candidate_signatures.add(record["signature"])
        raw_item = record.get("item") or {}
        if raw_item.get("url"):
            seen_urls.add(normalize_url(raw_item["url"]))
        if record.get("index") is not None:
            next_index = max(next_index, int(record["index"]) + 1)
        if record.get("state") == "pending_filter":
            waiting_for_screen[record["signature"]] = asyncio.Event()
            inflight.set_stage(record.get("index", record["signature"]), "waiting_parse")
        elif record.get("state") == "pending_store":
            waiting_for_screen[record["signature"]] = asyncio.Event()
            waiting_for_screen[record["signature"]].set()
            inflight.set_stage(record.get("index", record["signature"]), "waiting_store")
            if record["signature"] in committed_signatures and record.get("stream2_id"):
                await streams.finish_store(record["signature"], record["stream2_id"])
                inflight.finish(record.get("index", record["signature"]))
        if record.get("state") in ("pending_store", "excluded", "stored"):
            outcome_data = json.loads(record.get("filter_result") or "{}")
            if outcome_data and not any(o.index == int(record.get("index", -1)) for o in outcomes):
                restored = FilterOutcome.model_validate(outcome_data)
                if restored.status == "kept":
                    restored.identity = record.get("article_identity")
                    if restored.identity is None:
                        restored.identity = str(item_identity(
                            NewsItem.model_validate(record["item"]), owner_id))
                outcomes.append(restored)
    if unproven_replays:
        log_event(logger, logging.WARNING, "workflow_unproven_stored_candidates_replayed",
                  run_id=run_id, count=unproven_replays)
    counts_at_start = await streams.pending_counts()
    progress["pending_filter"] = counts_at_start["pending_filter"]
    progress["pending_store"] = counts_at_start["pending_store"]
    existing_ids = {str(row.id) for row in existing}
    kept_by_id = {o.identity: o for o in outcomes if o.status == "kept" and o.identity}
    qualified_ids = existing_ids | kept_by_id.keys()
    outcome_counts = Counter(outcome.status for outcome in outcomes)
    exclusion_reasons = Counter(outcome.reason for outcome in outcomes
                                if outcome.status in ("excluded", "insufficient"))
    matcher = KeywordFilter(settings)

    recorded_indices = {outcome.index for outcome in outcomes}

    def record_outcome(outcome):
        old = next((candidate for candidate in outcomes if candidate.index == outcome.index), None)
        if old is not None:
            outcomes[:] = [old for old in outcomes if old.index != outcome.index]
            outcome_counts[old.status] -= 1
            if old.status in ("excluded", "insufficient"):
                exclusion_reasons[old.reason] -= 1
            if old.status == "kept" and old.identity:
                still_qualified = any(candidate.identity == old.identity and candidate.status == "kept"
                                      for candidate in outcomes)
                if not still_qualified and old.identity not in existing_ids:
                    qualified_ids.discard(old.identity)
        recorded_indices.add(outcome.index)
        outcomes.append(outcome)
        outcome_counts[outcome.status] += 1
        if outcome.status in ("excluded", "insufficient"):
            exclusion_reasons[outcome.reason] += 1
        if outcome.status == "kept" and outcome.identity:
            qualified_ids.add(outcome.identity)

    async def source_done(source_index, source, items):
        progress["sources_done"] += 1

    def phase(name):
        progress["phase"] = name
        if not turn:
            log_event(logger, logging.INFO, "workflow_phase", run_id=run_id, phase=name)

    async def submit_candidate(item, index=None):
        nonlocal next_index
        url = normalize_url(str(item.url))
        signature = candidate_signature(item)
        if index is None:
            index = next_index
            next_index += 1
        candidate_signatures.add(signature)
        ready = waiting_for_screen.setdefault(signature, asyncio.Event())
        seen_urls.add(url)
        status, record = await streams.offer(signature, item, index=index)
        if status == "failed":
            raise RunStorageError(f"Redis 候选投递失败: {record.get('error_type', 'unknown')}")
        if status == "inserted":
            progress["collected"] += 1
            progress["queued_candidates"] += int(not record.get("duplicate_url", False))
            inflight.set_stage(index, "waiting_parse")
        else:
            record = record or await streams.candidate(signature)
            if record and record.get("state") == "pending_filter":
                inflight.set_stage(record.get("index", index), "waiting_parse")
            else:
                ready.set()
                return None
        return ready

    async def on_items(source_index, source, items):
        pending = []
        for item in items:
            async with candidate_admission_lock:
                # A request already in flight may finish while pausing; persist its
                # returned candidates without waiting on a high-watermark that can
                # no longer drain through new store transactions.
                await inflight.wait_allowed(check_active)
                if ready := await submit_candidate(item):
                    pending.append(ready)
        if max_items and getattr(source, "needs_query", False):
            # 各来源可并发，单个来源的下一条查询先等这一批的最终筛选结论。
            await asyncio.gather(*(ready.wait() for ready in pending))

    async def producer():
        nonlocal collection_done_at
        if turn and saved:
            from src.news.models import NewsItem
            # 旧检查点中的候选直接恢复为元数据，不再等待正文槽位。
            for index, raw, _ in saved.get("bodies", []):
                await submit_candidate(NewsItem.model_validate(raw), index)
        queries = await build_search_queries(crawl, settings, on_error=failures.report)

        async def source_gate():
            if not await check_active():
                return False
            return await inflight.wait_allowed(check_active)

        with span("workflow.sources"):
            result = await collect_result(
                crawl, on_error=failures.report,
                search_queries=queries, query_tags=search_query_tags(settings) if any(queries.values()) else {}, on_items=on_items, on_source=source_done, max_items=max_items,
                coordinator=coordinator, query_labels=matcher.labels,
                kept_rows=[(row.normalized_url, row.source_id, row.tags) for row in existing],
                initial_qualified={row.normalized_url for row in existing},
                polling=polling, page_store=streams,
                inflight_gate=source_gate,
            )
        progress["failed_sources"] = sum(
            1 for row in result.source_results if row.status == "failed")
        collection_done_at = round(perf_counter() - started, 6)
        if turn:
            progress.update(sources_done=len(result.source_results),
                            sources_total=sum(s.enabled for s in crawl.iter_sources()))
        phase("filter")
        producer_done.set()
        return result

    reporting_done = asyncio.Event()
    producer_done = asyncio.Event()
    filter_done = asyncio.Event()

    def current_progress():
        filter_failed = outcome_counts["failed"]
        # 三个指标互不混用：筛选淘汰只算正常业务未保留；处理异常只算非整源的程序失败；
        # 整源失败按失败信息来源数计。错误明细总表 error_count 仍单独保留。
        filter_excluded = outcome_counts["excluded"] + outcome_counts["insufficient"]
        processing_errors = sum(1 for error in failures.errors
                                if error.stage not in SOURCE_FAILURE_STAGES)
        failed = filter_failed + progress.get("failed_sources", 0)
        return dict(progress, filtered=len(outcomes),
                    filter_excluded_count=filter_excluded,
                    processing_error_count=processing_errors,
                    failed_source_count=progress.get("failed_sources", 0),
                    filter_failed=filter_failed, not_kept_reasons=dict(exclusion_reasons),
                    kept=len(qualified_ids), failed=failed,
                    **inflight.snapshot())

    async def report_progress():
        from src.tasks.runs import save_workflow_progress
        previous = None
        while True:
            if turn and reporting_done.is_set():
                return
            current = current_progress()
            if previous != current and (not turn or perf_counter() - started >= 1):
                try:
                    await save_workflow_progress(session_factory, run_id, version, current_progress)
                except ExecutionLost:
                    if not await check_active(force=True):
                        return
                    raise
                previous = current
            if reporting_done.is_set():
                return
            try:
                await asyncio.wait_for(reporting_done.wait(), timeout=1)
            except TimeoutError:
                pass

    async def screen_batch(messages):
        timing.setdefault("first_filter_started_after_seconds", round(perf_counter() - started, 6))

        fresh = []
        invalid = {}
        for message_id, signature, record in messages:
            index = int(record["index"])
            item = NewsItem.model_validate(record["item"])
            url = normalize_url(str(item.url))
            progress["resolved"] += 1
            progress["missing"] += int(not item.content.strip())
            try:
                validate_public_url(str(item.url))
            except ValueError:
                invalid[index] = FilterOutcome(index=index, status="excluded",
                                               reason="URL 安全校验未通过")
            else:
                fresh.append((message_id, signature, index, url, item, record))
            inflight.set_stage(index, "parsing")
        batch_outcomes = []
        if fresh:
            timing["filter_batches"] += 1
            items = [entry[4] for entry in fresh]
            filter_started = perf_counter()
            with span("workflow.keyword_filter") as filter_span:
                filter_span.set_attribute("workflow.items", len(items))
                filtered = await filter_items(items, settings, on_error=failures.report,
                                              matcher=matcher)
            timing["keyword_filter_seconds"] = timing.get("keyword_filter_seconds", 0) + perf_counter() - filter_started
            batch_outcomes.extend(zip(fresh, filtered, strict=True))
        by_index = {entry[2]: (entry, outcome) for entry, outcome in batch_outcomes}
        for message_id, signature, record in messages:
            index = int(record["index"])
            item = NewsItem.model_validate(record["item"])
            url = normalize_url(str(item.url))
            if index in invalid:
                selected = (message_id, signature, index, url, item, record), invalid[index]
            else:
                selected = by_index[index]
            entry, outcome = selected
            item = entry[4]
            outcome.index = index
            identity = item_identity(item, owner_id)
            state, result = await streams.finish_filter(signature, message_id, outcome, identity)
            if result:
                outcome = FilterOutcome.model_validate(result)
                outcome.index = index
            if state == "pending_store" and outcome.status == "kept":
                outcome.identity = str(identity)
                outcome.tags = coordinator.record_kept(url, item.source, outcome.tags)
                qualified_ids.add(str(identity))
                inflight.set_stage(index, "waiting_store")
            else:
                inflight.finish(index)
            progress["pending_filter"] = max(0, progress.get("pending_filter", 0) - 1)
            progress["pending_store"] = progress.get("pending_store", 0) + int(state == "pending_store")
            record_outcome(outcome)
            if ready := waiting_for_screen.get(signature):
                ready.set()

    async def filter_ready():
        consumer = f"filter-{version}-{uuid4().hex[:8]}"
        while True:
            if not await check_active():
                return
            entries = await streams.read_filter(consumer, count=8)
            if entries:
                messages = []
                for message_id, fields in entries:
                    signature = fields.get("candidate")
                    record = await streams.candidate(signature) if signature else None
                    if record is None:
                        raise RunStorageError("待筛选消息缺少候选 Hash 数据")
                    messages.append((message_id, signature, record))
                async with screen_lock:
                    await screen_batch(messages)
                continue
            counts = await streams.pending_counts()
            progress["pending_filter"] = counts["pending_filter"]
            if producer_done.is_set() and counts["pending_filter"] == 0:
                return

    stored_messages = {}

    async def stored_batch(batch):
        for _, _, outcome, _signature in batch:
            if outcome is not None:
                message = stored_messages.pop(id(outcome), None)
                if message is None:
                    raise RunStorageError("数据库批次缺少 Redis Stream 消息映射")
                signature, message_id = message
                await streams.finish_store(signature, message_id)
                progress["pending_store"] = max(0, progress.get("pending_store", 0) - 1)
                inflight.finish(outcome.index)

    writer = await NewsBatchWriter(session_factory, run_id, version, progress=current_progress,
                                   on_stored=stored_batch).start()

    async def store_ready():
        consumer = f"store-{version}-{uuid4().hex[:8]}"
        while True:
            if not await check_active():
                return
            entries = await streams.read_store(consumer, count=100)
            if entries:
                for message_id, fields in entries:
                    signature = fields.get("candidate")
                    record = await streams.candidate(signature) if signature else None
                    if record is None:
                        raise RunStorageError("待入库消息缺少候选 Hash 数据")
                    if record.get("state") != "pending_store":
                        await streams.finish_store(signature, message_id)
                        continue
                    item = NewsItem.model_validate(record["item"])
                    outcome = FilterOutcome.model_validate(json.loads(record["filter_result"]))
                    outcome.index = int(record["index"])
                    outcome.identity = record.get("article_identity")
                    stored_messages[id(outcome)] = (signature, message_id)
                    inflight.set_stage(outcome.index, "storing")
                    await writer.submit(outcome.index + 1, item, outcome, signature)
                continue
            counts = await streams.pending_counts()
            progress["pending_store"] = counts["pending_store"]
            if filter_done.is_set() and counts["pending_store"] == 0:
                return

    async def repair_stalled_messages():
        """Bounded runtime compensation only after pending work stops progressing."""
        next_check = perf_counter() + 10
        while not reporting_done.is_set():
            try:
                await asyncio.wait_for(reporting_done.wait(), timeout=5)
                return
            except TimeoutError:
                pass
            if not await check_active():
                return
            if perf_counter() < next_check:
                continue
            counts = await streams.pending_counts()
            if counts["pending_filter"] or counts["pending_store"]:
                meta = await streams.redis.hgetall(streams.meta)
                last_progress = int(meta.get("last_progress_ms", "0") or 0)
                wall_ms = int(datetime.now().timestamp() * 1000)
                if wall_ms - last_progress >= 15000:
                    repaired = await streams.repair_missing_messages(limit=256)
                    if repaired:
                        log_event(logger, logging.WARNING, "workflow_runtime_messages_repaired",
                                  run_id=run_id, repaired=repaired,
                                  pending_filter=counts["pending_filter"],
                                  pending_store=counts["pending_store"])
            next_check = perf_counter() + 10

    try:
        async with asyncio.TaskGroup() as group:
            producer_task = group.create_task(producer())
            filtering = group.create_task(filter_ready())
            storing = group.create_task(store_ready())
            group.create_task(report_progress())
            group.create_task(repair_stalled_messages())
            await producer_task
            await filtering
            filter_done.set()
            phase("store")
            await storing
            await writer.close()
            if not await check_active():
                raise ExecutionLost("Workflow pause requested after current operations drained")
            reporting_done.set()
        collected = producer_task.result()
    except BaseException:
        await writer.abort()
        raise
    previous_time = timing.get("active_seconds", 0) + timing.get("handoff_wait_seconds", 0)
    if not turn or progress["sources_done"] >= progress["sources_total"]:
        timing.setdefault("collection_completed_after_seconds", round(previous_time + collection_done_at, 6))
    timing["filter_completed_after_seconds"] = round(previous_time + perf_counter() - started, 6)
    outcomes.sort(key=lambda outcome: outcome.index)
    timing["active_seconds"] = timing.get("active_seconds", 0) + perf_counter() - started
    if turn and (turn.pending or turn.deferred) and not coordinator.reached():
        progress.update(current_progress())
        if isinstance(turn.collection, dict):
            turn.collection.update(coordinator.export_state())
        await turn.park(session_factory, run_id, version, progress, dict(
            started=failures.started_at.isoformat(), timing=timing, progress=progress,
            collection=turn.collection, next_index=next_index, seen=list(seen_urls),
            candidate_signatures=list(candidate_signatures), enrich_failed=enrich_failed,
            polling=polling.export_state() if polling is not None else None,
            outcomes=[o.model_dump(mode="json", exclude={"summary"}) for o in outcomes]))
        return None

    # 报告和最终结果只使用 MySQL 本轮实际保存的 kept 数据。
    async with session_factory() as session:
        kept_news = await load_kept_news(session, run_id, owner_id)
        kept_rows = (await session.execute(select(
            collection_observations.c.news_item_id, collection_observations.c.tags,
            collection_observations.c.position,
        ).where(collection_observations.c.run_id == run_id,
                collection_observations.c.filter_status == "kept")
            .order_by(collection_observations.c.position))).mappings().all()
    redis_meta = await streams.redis.hgetall(streams.meta)
    progress["duplicate_urls"] = int(redis_meta.get("duplicate_urls", progress["duplicate_urls"]))
    summary = statistics(collected, outcomes)
    summary["parse_valid_count"] = progress["collected"]
    summary["duplicate_urls_before_queue"] = progress["duplicate_urls"]
    summary["queued_candidates"] = progress["queued_candidates"]
    summary["max_items"] = max_items
    summary["inflight_high"] = inflight.high
    summary["inflight_low"] = inflight.low
    if polling is not None and polling.enabled:
        summary["polling"] = {
            "section_quotas": polling.quotas,
            "section_limits": {section.label: polling.limits[section.key]
                               for section in polling.sections},
        }
    summary["execution"] = timing
    identities = sorted({str(row["news_item_id"]) for row in kept_rows})
    summary["report_ids"] = identities
    summary["filter"]["kept"] = len(identities)
    if topics_mode:
        summary["report_topics"] = {
            str(topic.id): {"title": topic.title, "ids": sorted({
                str(row["news_item_id"]) for row in kept_rows
                if any(f"{topic.title} / {section.title}" in (row["tags"] or [])
                       for section in topic.sections)
            })} for topic in settings.keyword.topics
        }
    enrichment_summary = {
        "enrich_failed_count": enrich_failed,
        "stored_observations": len(kept_rows),
        "stored_unique_identities": len(identities),
        "kept_observations": len(kept_rows),
        "kept_unique_identities": len(identities),
    }
    errors, error_store_failed = await failures.summarize()
    summary["diagnostics"] = build_diagnostics(
        collected, outcomes, summary, errors, enrichment_summary,
        dict(Counter(o.status for o in outcomes)), max_items,
    )
    result = build_run_result(
        run_id, collected, outcomes, kept_news, summary, enrichment_summary,
        errors, error_store_failed,
    )
    # 最终结果只携带 MySQL 中本轮 kept 的记录；释放候选原文引用。
    collected.items = []
    result.summary["report_ids"] = identities
    if topics_mode:
        result.summary["report_topics"] = summary["report_topics"]
    try:
        await streams.begin_finalize()
        await finish_streamed_run(session_factory, run_id, version, result)
        try:
            await streams.clear_after_completion()
        except Exception as exc:
            log_event(logger, logging.WARNING, "workflow_redis_cleanup_failed", run_id=run_id,
                      error_type=type(exc).__name__)
    except ExecutionLost:
        raise
    except Exception as exc:
        raise RunStorageError("最终元数据入库失败，已提交的入选资讯保留；查看本轮错误记录或应用日志") from exc
    log_event(logger, logging.INFO, "run_finished", run_id=run_id, status=result.status)
    try:
        saved = await load_run(session_factory, run_id)
        if saved is not None:
            return saved.model_copy(update={"errors": result.errors})
    except Exception:
        log_event(logger, logging.WARNING, "committed_result_read_failed", run_id=run_id)
    return result


def statistics(collection, outcomes):
    sources = collection.source_results
    counts = Counter(o.status for o in outcomes)
    return {
        "sources": len(sources),
        "source_statuses": dict(Counter(s.status for s in sources)),
        "raw_count_known": sum(s.raw_count_known for s in sources),
        "raw_count_unknown_sources": [s.source_id for s in sources if s.raw_unknown_count],
        "examined_count": sum(s.examined_count for s in sources),
        "parse_valid_count": len(collection.items),
        "parse_skipped_count": sum(s.skipped_count for s in sources),
        "search_duplicate_count": sum(s.duplicate_count for s in sources),
        "search_limited_count": sum(s.limited_count for s in sources),
        "unexamined_count_known": sum(s.unexamined_count_known for s in sources),
        "filter": {status: counts[status] for status in ("kept", "excluded", "insufficient", "failed")},
        "excluded_by_reason": dict(Counter(
            " ".join(outcome.reason.split()) for outcome in outcomes if outcome.status == "excluded"
        )),
        "max_items_limited_count": collection.max_items_limited_count,
        "unique_valid_count": collection.unique_url_count,
        "collection_stop_reason": collection.stop_reason,
        "balance_limited_count": collection.balance_limited_count,
    }


def build_diagnostics(collection, outcomes, summary, errors, enrichment_summary,
                      keyword_stats, max_items):
    """分阶段统计正常排除、请求失败和后续处理失败，供任务详情展示。"""
    source_status = Counter(source.status for source in collection.source_results)
    error_stages = Counter(error.stage for error in errors)
    outcome_counts = Counter(outcome.status for outcome in outcomes)
    failures = [{"stage": failure.stage, "source_id": failure.source_id,
                 "attempts": failure.attempts, "trace_id": failure.trace_id,
                 "error": failure.error.model_dump(mode="json")}
                for failure in collection.failures]
    failures.extend({"stage": error.stage, "source_id": error.source_id,
                     "attempts": error.attempts, "trace_id": error.trace_id,
                     "error": error.error.model_dump(mode="json")}
                    for error in errors if error.stage not in ("fetch", "parse", "search"))
    funnel = {
        "sources": {
            "total": len(collection.source_results),
            "success": source_status.get("success", 0),
            "empty": source_status.get("empty", 0),
            "failed": source_status.get("failed", 0),
            "skipped": source_status.get("skipped", 0),
        },
        "search": {
            "raw_count_known": summary.get("raw_count_known", 0),
            "plan_failed": error_stages.get("search", 0),
            "request_failed": sum(1 for failure in collection.failures if failure.stage == "fetch"),
        },
        "parse": {
            "valid": summary.get("parse_valid_count", len(collection.items)),
            "unique_valid": collection.unique_url_count,
            "skipped": summary.get("parse_skipped_count", 0),
        },
        "limit": {
            "max_items": max_items,
            "global_dropped": collection.max_items_limited_count,
            "source_dropped": summary.get("search_limited_count", 0),
            "balance_dropped": summary.get("balance_limited_count", 0),
            "stop_reason": summary.get("collection_stop_reason"),
        },
        "keyword": {status: keyword_stats.get(status, 0)
                    for status in ("kept", "excluded", "failed")},
        "duplicate": {"search": summary.get("search_duplicate_count", 0)},
        "enrich": {"failed": enrichment_summary.get("enrich_failed_count", 0)},
        "store": {"failed": error_stages.get("store", 0)},
        "final": {status: outcome_counts.get(status, 0)
                  for status in ("kept", "excluded", "insufficient", "failed")},
    }
    metrics = metric_counts(outcomes, errors, summary)
    return {
        "funnel": funnel,
        "stages": dict(error_stages),
        "failure_count": len(failures),
        "failures": failures,
        "metrics": metrics,
        "not_kept_reasons": dict(Counter(outcome.reason for outcome in outcomes
                                          if outcome.status in ("excluded", "insufficient"))),
    }


def metric_counts(outcomes, errors, summary):
    """项目统一口径：筛选淘汰（资讯数）、处理异常（非整源错误记录数）、整源失败（来源数）。"""
    statuses = Counter(outcome.status for outcome in outcomes)
    source_statuses = summary.get("source_statuses") or {}
    return {
        "filter_excluded": int(statuses.get("excluded", 0) + statuses.get("insufficient", 0)),
        "processing_errors": sum(1 for error in errors
                                 if error.stage not in SOURCE_FAILURE_STAGES),
        "failed_sources": int(source_statuses.get("failed", 0)),
    }


def build_run_result(run_id, collected, outcomes, accepted, summary, enrichment_summary,
                     errors, error_store_failed):
    summary["report_ids"] = sorted({o.identity for o in outcomes if o.status=="kept" and o.identity})
    summary.update(enrichment_summary)
    metrics = metric_counts(outcomes, errors, summary)
    summary["filter_excluded_count"] = metrics["filter_excluded"]
    summary["processing_error_count"] = metrics["processing_errors"]
    summary["failed_source_count"] = metrics["failed_sources"]
    if isinstance(summary.get("diagnostics"), dict):
        summary["diagnostics"]["metrics"] = metrics
    target = summary.get("max_items")
    if target is not None:
        kept = enrichment_summary.get("stored_unique_identities", len(accepted))
        summary["target_shortfall"] = max(0, target - kept)
        summary["completion_reason"] = ("target_reached" if kept >= target else
                                        "errors_limited" if errors or error_store_failed else
                                        "sources_exhausted")
    summary.update({
        "error_records": len(errors), "error_store_failed": error_store_failed,
        "errors_by_stage": dict(Counter(e.stage for e in errors)),
    })
    if not accepted:
        summary["empty_reason"] = (
            "no_matching_items" if any(o.status == "excluded" for o in outcomes) else
            "information_insufficient" if any(o.status == "insufficient" for o in outcomes) else
            "processing_failed" if errors else "sources_empty")
    any_completed = any(o.status != "failed" for o in outcomes) or (
        not collected.items and any(s.status == "empty" for s in collected.source_results))
    status = "partial" if (errors or error_store_failed) and any_completed else (
        "failed" if errors or error_store_failed else "success")
    return PipelineResult(run_id=run_id, status=status,
        collection=collected.model_copy(update={"items": accepted}),
        outcomes=outcomes, errors=errors, summary=summary)
