"""资讯提取服务。串起采集、解析、筛选、补字段、汇总和最终提交。

负责领取和续期执行权，遇到中断整轮的异常时标注阶段并上报。"""
import asyncio
import json
from hashlib import sha256
from src.tracing import log_event, log_exception_once, span
import logging
import re
from collections import Counter
from contextlib import AsyncExitStack
from math import ceil
from time import perf_counter
from datetime import datetime
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from yaml import YAMLError

from config.connect_settings import DatabaseSettings
from config.crawl_settings import CrawlSettings
from config.filter_settings import FilterSettings, topics_task_name
from src.news.collect import CollectionCoordinator, collect_result
from src.db.database import ExecutionLost
from src.db.batch_writer import NewsBatchWriter, PendingWriteError
from src.news.enrich import enrich_news
from src.db.failures import ProcessingError, RunFailureRecorder, SOURCE_FAILURE_STAGES
from src.news.filter import (
    BasicFilter, KeywordFilter, build_search_queries, filter_items, load_filter_settings, search_query_tags,
)
from config.snapshot_settings import restore_settings, snapshot_settings
from src.schemas import PipelineResult
from src.db.save_run_results import finish_run
from src.service.run_service import (begin_run, get_run_execution, get_run_record, maintain_run_lease,
                                     load_run, mark_terminated, raise_if_lease_lost, require_run, submit_run)
from src.service.source_service import authorized_crawl
from src.service.account_service import resolve_preferences
from src.service.personal_source_service import directory, merge_directory
from src.service.device_service import local_execution
from src.service.workflow.rerank import HybridReranker
from src.service.workflow.ingest import NewsIngestService
from src.service.workflow.metadata import apply_url_metadata, fetch_url_metadata, needs_url_metadata
from src.service.workflow.scheduling import InflightTracker, PollingController
from src.service.workflow.stage import current_stage, WorkflowStage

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
    """为有目标条数的 Workflow 生成公平采集配额。

    单来源收录配额限制通过数，候选扫描配额略宽以容忍排除项；来源很少时允许
    单个来源补足目标。分类配额按小标题/类别均分目标。
    """
    if not max_items:
        return {}
    enabled = [source for source in crawl.iter_sources() if source.enabled]
    sources = len(enabled)
    source_quota = max(
        crawl.min_source_quota,
        ceil(max_items * crawl.per_source_share),
        ceil(max_items / max(1, sources)),
    )
    groups = len(settings.keyword.groups())
    # 小标题配额至少按均分目标，也可随单来源占比放宽；否则少数高命中分类会被硬截断。
    tag_limit = (max(1, ceil(max_items / groups), ceil(max_items * crawl.per_source_share))
                 if groups else None)
    if tag_limit is not None:
        # 单来源配额不高于单分类配额（除非来源很少，必须允许一个来源跨分类补足目标），
        # 避免单个来源靠连续换查询占满多个小标题。
        source_quota = max(ceil(max_items / max(1, sources)),
                           min(source_quota, tag_limit))
    # 热点/订阅来源通常按热榜排序，与垂类关键词命中率低；给它们每来源更小的探索份额，
    # 把预算留给能按关键词检索的来源，同时仍让它们参与轮转而不是完全跳过。
    fair_share = ceil(max_items / max(1, sources))
    source_scan = max(source_quota * 2, 3)
    fixed_cap = min(source_scan, max(3, 2 * fair_share))
    source_scan_limits = {
        source.id: (source_scan
                    if source.adapter == "platforms" and (
                        getattr(source, "needs_query", False) or getattr(source, "query", None))
                    else fixed_cap)
        for source in enabled
    }
    return {"source_limit": source_quota, "source_scan_limit": source_scan,
            "source_scan_limits": source_scan_limits,
            "tag_limit": tag_limit}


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
        from config.agent_settings import load_agent_snapshot
        analysis = load_agent_snapshot(body.question)
        analysis["tool_result_protocol"] = "direct_v1"
        from src.service.investigation_policy import apply_scope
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
            from config.snapshot_settings import restore_crawl_settings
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
    if owner_id is not None and "hybrid_threshold" in preferences:
        settings = settings.model_copy(update={"hybrid_threshold": preferences["hybrid_threshold"]})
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
    if settings.keyword.groups():
        from src.news.embedding import available as embedding_available
        if not embedding_available(settings):
            raise InvalidRunSettings("本地 BGE-M3 语义筛选模型文件缺失，无法创建语义筛选任务。")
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
            from src.service.account_service import get_preferences
            preferences = await get_preferences(sessions, owner_id)
            snapshot = await asyncio.to_thread(prepare_run, body, preferences, owner_id=owner_id,
                                               personal=await directory(sessions, owner_id))
        if snapshot.get("analysis") is not None:
            from src.service.llm_service import configure_analysis
            snapshot["analysis"] = await configure_analysis(sessions, owner_id, snapshot["analysis"],
                provider=body.analysis_provider, model=body.analysis_model)
            if snapshot["analysis"].get("investigation_scope") == "library":
                snapshot["analysis"].update(collection=None, provider_search=None, content_fetch=None)
    except InvalidRunSettings:
        raise
    except (ValueError, OSError, YAMLError) as exc:
        from src.service.credential_service import CredentialUnavailable
        if isinstance(exc, CredentialUnavailable):
            raise InvalidRunSettings(str(exc)) from None
        raise InvalidRunSettings("任务配置无效，请检查服务器模型目录、来源和个人凭据。") from None
    from src.reports.overview import version
    snapshot["report_version"] = version(snapshot)
    run_id = await submit_run(sessions, snapshot, body.run_id, owner_id=owner_id, limits=limits)
    return await require_run(sessions, run_id, owner_id=owner_id)


async def run_pipeline(crawl_settings=None, filter_settings=None, *, run_id=None,
                       session_factory=None, transport=None, enrich=None, prepared_snapshot=None, staged=False):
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
        if owner_id is not None:
            from src.service.source_service import executable_crawl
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
        # 用户本机采集元数据，关键词筛选和入库与采集并发。
        if owner_id is not None and transport is None:
            if staged:
                turn = await WorkflowStage.load(session_factory, run_id, version, crawl.local_fetch_window)
                cleanup.callback(current_stage.reset, current_stage.set(turn))
            try:
                with span("workflow.collect_filter"), local_execution(session_factory, run_id, version, "workflow"):
                    return await _run_streaming_workflow(
                        session_factory=session_factory, run_id=run_id, version=version,
                        crawl=crawl, settings=settings, owner_id=owner_id, snapshot=snapshot,
                        failures=failures, check_active=check_active, max_items=max_items,
                        enrich=enrich,
                    )
            except PendingWriteError:
                stage = "store"
                raise
        with span("workflow.collect_filter"), local_execution(session_factory, run_id, version, "workflow"):
            collected, outcomes, timing = await select_news(
                crawl, settings, transport=transport, on_error=failures.report,
                check_active=check_active, max_items=max_items,
            )
        keyword_stats = dict(Counter(o.status for o in outcomes))
        semantic_stats = None
        body_missing = None
        stage = "statistics"
        summary = statistics(collected, outcomes)
        summary["max_items"] = snapshot.get("max_items")
        if settings.keyword.topics and collected.items:
            summary["sections"] = [[str(section.id) for topic in settings.keyword.topics
                                    for section in topic.sections
                                    if f"{topic.title} / {section.title}" in outcome.tags]
                                   for outcome in outcomes]
        summary["execution"] = timing
        log_event(logger, logging.INFO, "statistics", run_id=run_id, collected=len(collected.items))
        stage = "enrich"
        with span("workflow.enrich"):
            accepted, enrichment_summary = await enrich_news(collected, outcomes, enrich, failures.report, owner_id=owner_id)
        stage = "statistics"
        if settings.keyword.topics:
            enrichment_summary["stored_observations"] = len(accepted)
            enrichment_summary["stored_unique_identities"] = enrichment_summary["kept_unique_identities"]
            summary["report_topics"] = {str(t.id):{"title":t.title,"ids":sorted({
                o.identity for o in outcomes if o.identity and o.status=="kept" and
                any(str(s.id) in summary["sections"][o.index] for s in t.sections)})}
                for t in settings.keyword.topics}
        errors, error_store_failed = await failures.summarize()
        summary["diagnostics"] = build_diagnostics(
            collected, outcomes, summary, errors, enrichment_summary,
            keyword_stats, semantic_stats, body_missing, max_items,
        )
        result = build_run_result(
            run_id, collected, outcomes, accepted, summary, enrichment_summary, errors, error_store_failed,
        )
        stage = "store"
        with span("workflow.store"):
            return await commit_run(session_factory, run_id, version, result, collected.items)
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
                                  owner_id, snapshot, failures, check_active, max_items, enrich):
    """用户 Workflow：采集→URL 处理→筛选→仅入选项进入 BatchWriter 的流式流水线。"""
    from src.db.tables import collection_observations, news_items
    from src.news.filter import FilterOutcome, build_search_queries, filter_items
    from src.news.parse import normalize_url
    from src.news.page_fetch import validate_public_url
    from src.news.enrich import item_identity
    from src.news.preprocess import simhash64
    from src.db.save_run_results import finish_streamed_run
    from src.service.news_service import load_kept_news

    started = perf_counter()
    topics_mode = bool(settings.keyword.topics)
    queue: asyncio.Queue = asyncio.Queue()
    waiting_for_screen = {}
    screen_lock = asyncio.Lock()
    candidate_signatures = set()
    outcomes = []
    next_index = 0
    seen_urls = set()
    semantic_stats = None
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
        per_keyword_limit=getattr(crawl, "keyword_source_limit", None),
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
    existing_ids = {str(row.id) for row in existing}
    kept_by_id = {o.identity: o for o in outcomes if o.status == "kept" and o.identity}
    # 近期资讯提供 SimHash 指纹；加载有界，不做全表扫描。
    ingest = await NewsIngestService.load(session_factory, owner_id, settings)
    matcher = BasicFilter(settings)
    hybrid = HybridReranker.create(settings)
    if settings.keyword.groups() and hybrid is None:
        raise RuntimeError("本地 BGE-M3 语义筛选模型不可用")

    async def source_done(source_index, source, items):
        progress["sources_done"] += 1

    def phase(name):
        progress["phase"] = name
        if not turn:
            log_event(logger, logging.INFO, "workflow_phase", run_id=run_id, phase=name)

    async def submit_candidate(item, index=None):
        nonlocal next_index
        try:
            validate_public_url(str(item.url))
        except ValueError:
            if index is None:
                index = next_index
                next_index += 1
            progress["collected"] += 1
            outcomes.append(FilterOutcome(index=index, status="excluded", reason="URL 安全校验未通过"))
            return

        url = normalize_url(str(item.url))
        duplicate = url in seen_urls
        progress["duplicate_urls"] += int(duplicate)
        signature = sha256(json.dumps((
            url, item.source, item.title, item.source_excerpt, bool(item.search_query),
            sorted(set(item.search_tags)), str(item.published_at or ""), str(item.source_updated_at or ""),
            bool(item.content),
        ), ensure_ascii=False).encode()).hexdigest()
        if signature in candidate_signatures:
            return
        candidate_signatures.add(signature)
        if index is None:
            index = next_index
            next_index += 1

        if duplicate:
            # 新标题、摘要或搜索分类可以补充同一资讯；更新不再占一个队列位置。
            inflight.set_stage(index, "waiting_parse")
            if ready := waiting_for_screen.get(url):
                await ready.wait()
            if check_active:
                await check_active()
            async with screen_lock:
                progress["collected"] += 1
                await screen_batch([(index, url, item)])
            return

        seen_urls.add(url)
        ready = waiting_for_screen[url] = asyncio.Event()
        progress["collected"] += 1
        progress["queued_candidates"] += 1
        inflight.set_stage(index, "waiting_parse")
        queue.put_nowait((index, url, item))
        return ready

    async def on_items(source_index, source, items):
        pending = []
        for item in items:
            if ready := await submit_candidate(item):
                pending.append(ready)
        if max_items and getattr(source, "needs_query", False):
            # 各来源可并发，单个来源的下一条查询先等这一批的最终筛选结论。
            await asyncio.gather(*(ready.wait() for ready in pending))

    async def producer():
        nonlocal collection_done_at
        if turn and saved:
            from src.news.parse import NewsItem
            # 旧检查点中的待补正文候选直接恢复元数据，不再等待正文槽位。
            for index, raw, _ in saved.get("bodies", []):
                await submit_candidate(NewsItem.model_validate(raw), index)
        queries = await build_search_queries(crawl, settings, on_error=failures.report)
        with span("workflow.sources"):
            result = await collect_result(
                crawl, transport=None, on_error=failures.report,
                search_queries=queries, query_tags=search_query_tags(settings) if any(queries.values()) else {}, on_items=on_items, on_source=source_done, max_items=max_items,
                local_collection=True,
                coordinator=coordinator, query_labels=matcher.labels,
                kept_rows=[(row.normalized_url, row.source_id, row.tags) for row in existing],
                initial_qualified={row.normalized_url for row in existing},
                polling=polling, inflight_gate=inflight.wait_allowed,
            )
        progress["failed_sources"] = sum(
            1 for row in result.source_results if row.status == "failed")
        collection_done_at = round(perf_counter() - started, 6)
        if turn:
            progress.update(sources_done=len(result.source_results),
                            sources_total=sum(s.enabled for s in crawl.iter_sources()))
        phase("filter")
        queue.put_nowait(None)
        return result

    reporting_done = asyncio.Event()

    def current_progress():
        filter_failed = sum(o.status == "failed" for o in outcomes)
        # 三个指标互不混用：筛选淘汰只算正常业务未保留；处理异常只算非整源的程序失败；
        # 整源失败按失败信息来源数计。错误明细总表 error_count 仍单独保留。
        filter_excluded = sum(o.status in ("excluded", "insufficient") for o in outcomes)
        processing_errors = sum(1 for error in failures.errors
                                if error.stage not in SOURCE_FAILURE_STAGES)
        failed = filter_failed + progress.get("failed_sources", 0)
        reasons = dict(Counter(o.reason for o in outcomes
                               if o.status in ("excluded", "insufficient")))
        return dict(progress, filtered=len(outcomes),
                    filter_excluded_count=filter_excluded,
                    processing_error_count=processing_errors,
                    failed_source_count=progress.get("failed_sources", 0),
                    filter_failed=filter_failed, not_kept_reasons=reasons,
                    kept=len(existing_ids | kept_by_id.keys()), failed=failed,
                    **inflight.snapshot())

    async def report_progress():
        from src.service.run_service import save_workflow_progress
        previous = None
        while True:
            if turn and reporting_done.is_set():
                return
            current = current_progress()
            if previous != current and (not turn or perf_counter() - started >= 1):
                await save_workflow_progress(session_factory, run_id, version, current_progress)
                previous = current
            if reporting_done.is_set():
                return
            try:
                await asyncio.wait_for(reporting_done.wait(), timeout=1)
            except TimeoutError:
                pass

    async def screen_batch(batch):
        nonlocal next_index, hybrid
        timing.setdefault("first_filter_started_after_seconds", round(perf_counter() - started, 6))

        fresh = []
        for index, url, item in batch:
            if index is None:
                index = next_index
                next_index += 1
            progress["resolved"] += 1
            progress["missing"] += int(not item.content.strip())
            fresh.append((index, url, item))
            inflight.set_stage(index, "parsing")
        if fresh:
            # 只有标题或摘要缺失的候选才解析 URL 补字段；完整候选直接进入语义筛选。
            missing_metadata = [
                position for position, (_, _, item) in enumerate(fresh) if needs_url_metadata(item)
            ]
            if missing_metadata:
                async def fetch_metadata(position):
                    _, _, item = fresh[position]
                    try:
                        return await fetch_url_metadata(crawl, item.url)
                    except ExecutionLost:
                        raise
                    except Exception as exc:
                        return exc

                fetched = await asyncio.gather(*(fetch_metadata(position)
                                                 for position in missing_metadata))
                reported = set()
                for position, result in zip(missing_metadata, fetched, strict=True):
                    index, url, item = fresh[position]
                    if isinstance(result, BaseException):
                        if url not in reported:
                            reported.add(url)
                            await failures.report(ProcessingError(
                                stage="content", source_id=item.source,
                                item_positions=[index + 1], error_type=type(result).__name__,
                                reason="标题或摘要缺失，URL 补全失败", key=f"metadata:{url}",
                            ))
                        continue
                    fresh[position] = (index, url, apply_url_metadata(item, result))
            timing["filter_batches"] += 1
            items = [item for _, _, item in fresh]
            with span("workflow.semantic_filter") as semantic_span:
                semantic_span.set_attribute("workflow.items", len(items))
                batch_outcomes = await filter_items(items, settings, on_error=failures.report,
                                                   matcher=matcher)
            for (index, _, _), outcome in zip(fresh, batch_outcomes, strict=True):
                outcome.index = index
            kept_before_semantic = [o.index for o in batch_outcomes if o.status == "kept"]
            for token in kept_before_semantic:
                inflight.set_stage(token, "waiting_embedding")
            if hybrid is not None and kept_before_semantic:
                for token in kept_before_semantic:
                    inflight.set_stage(token, "embedding")
                batch_outcomes = await asyncio.to_thread(hybrid.rerank, items, batch_outcomes)
            for outcome in batch_outcomes:
                if outcome.index in kept_before_semantic:
                    if outcome.status == "kept":
                        inflight.set_stage(outcome.index, "waiting_store")
                    else:
                        inflight.finish(outcome.index)
                else:
                    inflight.finish(outcome.index)
            existing_urls = None
            for (index, url, item), outcome in zip(fresh, batch_outcomes, strict=True):
                outcome.index = index
                if outcome.status == "kept":
                    fingerprint = int(simhash64(item.title, item.source_excerpt or ""), 16)
                    if ingest.near_duplicate(item.source, url, fingerprint):
                        if existing_urls is None:
                            existing_urls = await ingest.existing_urls(
                                key for (_, key, _), result in zip(fresh, batch_outcomes, strict=True)
                                if result.status == "kept")
                        if url not in existing_urls:
                            outcome.status, outcome.reason, outcome.tags = "excluded", "SimHash 近似重复", []
                    if outcome.status == "kept":
                        await keep_or_enrich(outcome, item)
                        if outcome.status == "kept":
                            ingest.remember(item.source, url, fingerprint)
                if outcome.status != "kept":
                    inflight.finish(index)
                outcomes.append(outcome)

    async def filter_ready():
        while True:
            first = await queue.get()
            if first is None:
                return
            batch = [first]
            done = False
            while len(batch) < 8 and not queue.empty():
                entry = queue.get_nowait()
                if entry is None:
                    done = True
                    break
                batch.append(entry)
            if check_active:
                await check_active()
            async with screen_lock:
                await screen_batch(batch)
                for _, url, _ in batch:
                    waiting_for_screen.pop(url).set()
            if done:
                return

    async def keep_or_enrich(outcome, item):
        nonlocal enrich_failed
        try:
            candidate = enrich(item) if enrich else item
            candidate = type(item).model_validate(candidate.model_dump())
            if candidate.source != item.source or candidate.channel != item.channel:
                raise ValueError("补字段不能改变来源")
            outcome.identity = str(item_identity(candidate, owner_id))
        except Exception as exc:
            enrich_failed += 1
            outcome.status = "failed"
            outcome.reason = "必要字段补齐失败"
            outcome.tags = []
            outcome.summary = None
            await failures.report(ProcessingError(
                stage="enrich", source_id=item.source, item_positions=[outcome.index + 1],
                error_type=type(exc).__name__, reason=outcome.reason,
            ))
            return
        outcome.tags = coordinator.keep(
            normalize_url(str(candidate.url)), candidate.source, outcome.tags,
            keyword=item.search_query,
            keyword_limit=polling.keyword_limit(item) if polling is not None else None,
        )
        if not outcome.tags:
            outcome.status, outcome.reason, outcome.identity = "excluded", "收录配额已满", None
            return
        previous = kept_by_id.get(outcome.identity)
        if previous is not None:
            previous.tags = list(dict.fromkeys([*previous.tags, *outcome.tags]))
            outcome.status, outcome.reason, outcome.tags = "excluded", "URL 重复，命中分类已合并", []
            outcome.identity = None
            inflight.set_stage(previous.index, "storing")
            await writer.submit(previous.index + 1, candidate, previous)
        else:
            kept_by_id[outcome.identity] = outcome
            inflight.set_stage(outcome.index, "storing")
            await writer.submit(outcome.index + 1, candidate, outcome)

    def stored_batch(batch):
        for _, _, outcome in batch:
            if outcome is not None:
                inflight.finish(outcome.index)

    writer = await NewsBatchWriter(session_factory, run_id, version, progress=current_progress,
                                   on_stored=stored_batch).start()
    try:
        async with asyncio.TaskGroup() as group:
            producer_task = group.create_task(producer())
            filtering = group.create_task(filter_ready())
            group.create_task(report_progress())
            await producer_task
            # 由筛选协程消费结束标志后再关闭写入器。
            await filtering
            phase("store")
            await writer.close()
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

    # 报告和最终结果只使用 PostgreSQL 本轮实际保存的 kept 数据。
    async with session_factory() as session:
        kept_news = await load_kept_news(session, run_id, owner_id)
        kept_rows = (await session.execute(select(
            collection_observations.c.news_item_id, collection_observations.c.tags,
            collection_observations.c.position,
        ).where(collection_observations.c.run_id == run_id,
                collection_observations.c.filter_status == "kept")
            .order_by(collection_observations.c.position))).mappings().all()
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
            "keyword_kept": dict(coordinator.keyword_kept),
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
        dict(Counter(o.status for o in outcomes)), semantic_stats,
        progress["missing"] if topics_mode else None, max_items,
    )
    result = build_run_result(
        run_id, collected, outcomes, kept_news, summary, enrichment_summary,
        errors, error_store_failed,
    )
    # 最终结果只携带 PostgreSQL 中本轮 kept 的记录；释放候选原文引用。
    collected.items = []
    result.summary["report_ids"] = identities
    if topics_mode:
        result.summary["report_topics"] = summary["report_topics"]
    try:
        await finish_streamed_run(session_factory, run_id, version, result)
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


async def _report_filter_failure(report, error, source_id, indices):
    if report is not None:
        # 此时还不知道最终合并顺序，先使用该来源内从 1 开始的位置编号。
        await report(error.model_copy(update={
            "source_id": source_id,
            "item_positions": [indices[i] + 1 for i in error.item_positions],
            "key": "source_filter",
        }))


async def _collect_and_filter(crawl, settings, *, search_queries=None,
                             transport=None, on_error=None, check_active=None, max_items=None):
    # 关键词计算很轻，单消费者足够，同时保留与采集重叠执行的有界队列。
    workers = 1
    queue = asyncio.Queue(maxsize=workers * 2)
    batch_size = 64
    by_source = {}
    matcher = KeywordFilter(settings)
    started = perf_counter()
    metrics = {"filter_concurrency": workers, "filter_batch_size": batch_size, "filter_batches": 0}
    active = peak = 0

    async def source_ready(source_index, source, items):
        for start in range(0, len(items), batch_size):
            indices = list(range(start, min(start + batch_size, len(items))))
            await queue.put((source_index, source.id, items, indices))

    async def produce():
        limits = collection_limits(crawl, settings, max_items)
        result = await collect_result(crawl, transport=transport, on_error=on_error,
                                      search_queries=search_queries, query_tags=search_query_tags(settings) if any((search_queries or {}).values()) else {}, on_source=source_ready,
                                      max_items=max_items,
                                      outcome_of=matcher.outcome if max_items else None,
                                      **limits)
        metrics["collection_completed_after_seconds"] = round(perf_counter() - started, 6)
        for _ in range(workers):
            await queue.put(None)
        return result

    async def consume():
        nonlocal active, peak
        while True:
            job = await queue.get()
            try:
                if job is None:
                    return
                source_index, source_id, originals, indices = job
                if check_active:
                    await check_active()
                metrics.setdefault("first_filter_started_after_seconds", round(perf_counter() - started, 6))
                metrics["filter_batches"] += 1
                active += 1
                peak = max(peak, active)

                async def report(error):
                    await _report_filter_failure(on_error, error, source_id, indices)

                try:
                    outcomes = await filter_items(
                        [originals[i] for i in indices], settings, on_error=report, matcher=matcher)
                    by_source.setdefault(source_index, []).extend(
                        outcome.model_copy(update={"index": indices[outcome.index]}) for outcome in outcomes)
                finally:
                    active -= 1
            finally:
                queue.task_done()

    async with asyncio.TaskGroup() as group:
        producer = group.create_task(produce())
        for _ in range(workers):
            group.create_task(consume())
        collected = await producer

    # 完成顺序可以不同；数据库编号仍按配置来源顺序及来源内顺序稳定排列。
    outcomes = []
    offset = 0
    for source_index, source in enumerate(collected.source_results):
        source_outcomes = sorted(by_source.get(source_index, []), key=lambda x: x.index)
        if [o.index for o in source_outcomes] != list(range(source.valid_count)):
            raise ValueError("来源筛选结果未完整对应输入")
        outcomes.extend(o.model_copy(update={"index": offset + o.index}) for o in source_outcomes)
        offset += source.valid_count
    metrics["filter_peak_concurrency"] = peak
    metrics["filter_completed_after_seconds"] = round(perf_counter() - started, 6)
    return collected, outcomes, metrics


async def select_news(crawl, settings, *, transport, on_error, check_active,
                      max_items=None):
    queries = await build_search_queries(crawl, settings, on_error=on_error)
    return await _collect_and_filter(
        crawl, settings, search_queries=queries, transport=transport,
        on_error=on_error, check_active=check_active, max_items=max_items)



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
                      keyword_stats, semantic_stats, body_missing, max_items):
    """分阶段统计正常排除、请求失败和后续处理失败，供任务详情展示。"""
    source_status = Counter(source.status for source in collection.source_results)
    error_stages = Counter(error.stage for error in errors)
    outcome_counts = Counter(outcome.status for outcome in outcomes)
    semantic = semantic_stats or {
        "considered": 0, "kept": 0, "below_threshold": 0,
        "duplicate": 0, "excluded_by_keyword": 0, "missing_body": 0,
    }
    failures = []
    for failure in collection.failures:
        failures.append({
            "stage": failure.stage, "source_id": failure.source_id,
            "error_type": failure.error_type, "reason": failure.reason,
            "attempts": failure.attempts, "http_status": failure.http_status,
        })
    for error in errors:
        # 来源级取数/解析/搜索失败已由 collection.failures 提供更结构化来源信息。
        if error.stage in ("fetch", "parse", "search"):
            continue
        source_id = None
        matched = re.match(r"^来源 ([^：]+)：", error.reason)
        if matched:
            source_id = matched.group(1)
        failures.append({
            "stage": error.stage, "source_id": source_id,
            "error_type": error.error_type, "reason": error.reason,
            "attempts": 1, "http_status": None,
        })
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
            "filter_window": summary.get("filter_window"),
            "stop_reason": summary.get("collection_stop_reason"),
        },
        "keyword": {status: keyword_stats.get(status, 0)
                    for status in ("kept", "excluded", "failed")},
        "duplicate": {
            "search": summary.get("search_duplicate_count", 0),
            "semantic": semantic.get("duplicate", 0),
        },
        "content": {
            "missing": (body_missing if body_missing is not None else
                        sum(1 for item in collection.items if not item.content.strip())),
            "failed": error_stages.get("content", 0),
        },
        "semantic": semantic,
        "enrich": {"failed": enrichment_summary.get("enrich_failed_count", 0)},
        "store": {"failed": error_stages.get("store", 0)},
        "final": {status: outcome_counts.get(status, 0)
                  for status in ("kept", "excluded", "insufficient", "failed")},
    }
    if semantic_stats is None:
        funnel.pop("semantic", None)
        funnel["duplicate"].pop("semantic", None)
        funnel.pop("content", None)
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


async def commit_run(sessions, run_id, version, result, originals):
    try:
        await finish_run(sessions, run_id, version, result, originals)
    except ExecutionLost:
        raise
    except Exception as exc:
        raise RunStorageError("最终入库失败，正常数据已回滚；查看本轮错误记录或应用日志") from exc
    log_event(logger, logging.INFO, "run_finished", run_id=run_id, status=result.status)
    # 返回主表的当前完整资讯，与以后查询同一批次的读取方式一致。
    try:
        saved = await load_run(sessions, run_id)
        if saved is not None:
            return saved.model_copy(update={"errors": result.errors})
    except Exception:
        log_event(logger, logging.WARNING, "committed_result_read_failed", run_id=run_id)
    return result.model_copy(update={
        "outcomes": [outcome for outcome in result.outcomes if outcome.status != "excluded"],
    })
