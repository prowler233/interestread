"""资讯提取服务。串起采集、解析、筛选、补字段、汇总和最终提交。

负责领取和续期执行权，遇到中断整轮的异常时标注阶段并上报。"""
import asyncio
from src.tracing import log_event, log_exception_once, span
import logging
import re
from collections import Counter
from contextlib import AsyncExitStack
from time import perf_counter
from datetime import datetime
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from yaml import YAMLError

from config.connect_settings import DatabaseSettings
from config.crawl_settings import CrawlSettings
from config.filter_settings import FilterSettings, topics_task_name
from src.news.collect import collect_result
from src.db.database import ExecutionLost
from src.db.batch_writer import NewsBatchWriter, PendingWriteError
from src.news.enrich import enrich_news
from src.db.failures import ProcessingError, RunFailureRecorder
from src.news.filter import build_search_queries, filter_items, load_filter_settings
from config.snapshot_settings import restore_settings, snapshot_settings
from src.schemas import PipelineResult
from src.db.save_run_results import finish_run
from src.service.run_service import (begin_run, get_run_execution, get_run_record, maintain_run_lease,
                                     load_run, mark_terminated, raise_if_lease_lost, require_run, submit_run)
from src.service.source_service import authorized_crawl
from src.service.account_service import resolve_preferences
from src.service.personal_source_service import directory, merge_directory
from src.service.device_service import local_execution
from src.service.workflow_stage_service import current_stage, WorkflowStage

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


class InvalidRunSettings(ValueError):
    """对外可显示的任务创建错误。"""


def prepare_run(body, preferences=None, *, owner_id=None, personal=None):
    """个人字段按请求 > 用户表 > 中性初值合并；系统策略独立读取服务端配置。"""
    keyword_fields = set(body.keyword.model_fields_set) if body.keyword is not None else set()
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
        from config.semantic_settings import snapshot as semantic_snapshot
        from config.agent_settings import load_agent_snapshot
        analysis = load_agent_snapshot(body.question)
        if analysis.get("phase_prompts"):
            analysis["semantic_v1"] = True
            analysis["phase_prompts"]["synthesis"] = analysis["phase_prompts"]["synthesis"].replace(
                "final={summary,", "final={title,headings,summary,") + (
                "\n填写纯文本报告标题 title。headings 按 finding_indices 顺序逐项填写 topic 主题和 subtitle 小标题，"
                "同一主题使用相同名称。没有发现时填空列表。禁止生成 HTML。")
            analysis["phase_prompts"]["executing"] += (
                "\n工具优先返回最相关正文片段。需核实上下文时按资讯 ID 分页读取原文。没有正文的线索只能 defer 后补取或 skip。")
        if analysis.get("collection") is not None:
            from config.snapshot_settings import restore_crawl_settings
            frozen = restore_crawl_settings(analysis["collection"], CrawlSettings.model_construct())
            analysis["collection"] = authorized_crawl(merge_directory(frozen, personal), owner_id).model_dump(
                mode="json", exclude={"newsnow": {"headers"}})
        return {"execution": selection, "analysis": analysis, "semantic": semantic_snapshot()}
    if body.keyword is not None and body.keyword.topics and task_type == "workflow":
        personal_keyword = preferences.get("keyword") or {}
        updates = {}
        if "threshold" not in keyword_fields and "threshold" in personal_keyword:
            updates["threshold"] = personal_keyword["threshold"]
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
            raise InvalidRunSettings("Workflow 来源包含不存在、未启用或未授权的条目，请重新选择可用来源。")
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
    from config.semantic_settings import snapshot as semantic_snapshot
    snapshot["semantic"] = semantic_snapshot()
    return snapshot


async def schedule_extraction(sessions, body, *, owner_id=None, limits=None, tracking=None):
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
    except InvalidRunSettings:
        raise
    except (ValueError, OSError, YAMLError) as exc:
        from src.service.credential_service import CredentialUnavailable
        if isinstance(exc, CredentialUnavailable):
            raise InvalidRunSettings(str(exc)) from None
        raise InvalidRunSettings("任务配置无效，请检查服务器模型目录、来源和个人凭据。") from None
    if tracking:
        snapshot["tracking"] = tracking
        snapshot["analysis"]["match_question"] = tracking["question"]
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
            current = merge_directory(CrawlSettings.load(), await directory(session_factory, owner_id))
            crawl = executable_crawl(snapshot["crawl"], current, owner_id)
            if not any(s.enabled for s in crawl.iter_sources()):
                raise InvalidRunSettings("已选来源均不可用，请重新选择")
        max_items = snapshot.get("max_items")
        if max_items is not None and (type(max_items) is not int or not 1 <= max_items <= 5000):
            raise InvalidRunSettings("任务快照的最大采集数量无效")
        stage = "filter"
        # 新用户流程：采集来源和正文都由用户本机执行，采集/筛选/入库真正并发。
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
        ranked = []
        semantic_details = []
        semantic_stats = None
        body_missing = None
        if settings.keyword.topics and collected.items:
            from src.news.semantic import workflow_bodies, rank
            stage = "semantic"
            with local_execution(session_factory,run_id,version,"workflow"):
                items = await workflow_bodies(
                    collected.items, session_factory, owner_id, crawl, check_active,
                    on_error=failures.report, allow_server_fallback=True,
                )
            body_missing = sum(1 for item in items if not item.content.strip())
            groups = {str(s.id):s.keywords for t in settings.keyword.topics for s in t.sections}
            topic_groups = {str(t.id): [str(s.id) for s in t.sections]
                            for t in settings.keyword.topics}
            labels = {str(s.id):f"{t.title} / {s.title}" for t in settings.keyword.topics for s in t.sections}
            ranked, semantic_details = await asyncio.to_thread(
                rank, items, owner_id, run_id, groups,
                settings.keyword.threshold, settings.keyword.exclude,
                require_body=True, details=True, topic_groups=topic_groups,
            )
            semantic_counts = Counter()
            for outcome, (item, tags, block, score), detail in zip(outcomes, ranked, semantic_details, strict=True):
                collected.items[outcome.index] = item
                if tags:
                    outcome.status = "kept"
                    outcome.tags = [labels[k] for k in tags]
                    outcome.reason = f"相似度 {score:.3f}"
                    outcome.summary = block
                    semantic_counts["kept"] += 1
                else:
                    outcome.status = "excluded"
                    outcome.tags = []
                    outcome.summary = None
                    if detail["duplicate"]:
                        outcome.reason = "URL 或正文重复已去重"
                        semantic_counts["duplicate"] += 1
                    elif detail["missing_body"]:
                        outcome.reason = "未获取正文"
                        semantic_counts["missing_body"] += 1
                    elif detail["exclude_hit"]:
                        outcome.reason = "命中排除关键词"
                        semantic_counts["excluded_by_keyword"] += 1
                    else:
                        outcome.reason = f"语义未达阈值（最高相似度 {score:.3f}，阈值 {settings.keyword.threshold}）"
                        semantic_counts["below_threshold"] += 1
            semantic_stats = {"considered": len(semantic_details), **{
                key: semantic_counts[key] for key in (
                    "kept", "below_threshold", "duplicate", "excluded_by_keyword", "missing_body")
            }}
        stage = "statistics"
        summary = statistics(collected, outcomes)
        summary["max_items"] = snapshot.get("max_items")
        if settings.keyword.topics and collected.items:
            summary["sections"] = [r[1] for r in ranked]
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
    from src.news.semantic import rank, workflow_bodies
    from src.db.save_run_results import finish_streamed_run
    from src.service.news_service import load_kept_news

    started = perf_counter()
    topics_mode = bool(settings.keyword.topics)
    if topics_mode:
        groups = {str(s.id): s.keywords for t in settings.keyword.topics for s in t.sections}
        topic_groups = {str(t.id): [str(s.id) for s in t.sections] for t in settings.keyword.topics}
        labels = {str(s.id): f"{t.title} / {s.title}" for t in settings.keyword.topics for s in t.sections}

    queue: asyncio.Queue = asyncio.Queue(maxsize=8)
    outcomes = []
    next_index = 0
    seen_urls = set()
    semantic_counts = Counter()
    semantic_stats = None
    body_missing = 0
    enrich_failed = 0
    timing = {"filter_concurrency": 1, "filter_batches": 0}
    collection_done_at = None

    workers = min(4, max(1, crawl.concurrency or 1))
    gate = asyncio.Semaphore(max(1, crawl.concurrency or 1))
    ready = asyncio.Queue(maxsize=128)
    ranked_seen = set()
    progress = {"collected": 0, "resolved": 0, "missing": 0, "failed_sources": 0,
                "phase": "collect",
                "sources_done": 0, "sources_total": sum(s.enabled for s in crawl.iter_sources())}

    turn = current_stage.get()
    saved = turn.state if turn else {}
    if saved:
        failures.started_at = datetime.fromisoformat(saved["started"])
        timing.update(saved["timing"])
        outcomes.extend(FilterOutcome.model_validate(o) for o in saved["outcomes"])
        seen_urls.update(saved["seen"])
        ranked_seen.update(saved["ranked"])
        next_index = saved["next_index"]
        semantic_counts.update(saved["counts"])
        semantic_stats = saved["semantic"]
        enrich_failed = saved["enrich_failed"]
        progress.update(saved["progress"], phase="collect")
        body_missing = progress["missing"]
        from src.db.database import now
        parked = datetime.fromisoformat(saved["parked_at"])
        elapsed = max(0, (now() - parked).total_seconds())
        with span("workflow.handoff_wait", run_id=run_id, start_time=int(parked.timestamp() * 1e9)) as wait:
            wait.set_attribute("workflow.outstanding", len(turn.prior))
        timing["handoff_wait_seconds"] = timing.get("handoff_wait_seconds", 0) + elapsed
    timing["stages"] = timing.get("stages", 0) + 1

    async def source_done(source_index, source, items):
        progress["sources_done"] += 1

    def phase(name):
        progress["phase"] = name
        if not turn:
            log_event(logger, logging.INFO, "workflow_phase", run_id=run_id, phase=name)

    async def on_items(source_index, source, items):
        progress["collected"] += len(items)
        for start in range(0, len(items), 64):
            await queue.put((None, items[start:start + 64]))

    async def producer():
        nonlocal collection_done_at
        if turn and saved:
            from src.news.parse import NewsItem
            # 未投递的缺正文项只恢复本轮空闲槽位所需的部分。
            available = turn.body_slots
            resumed = []
            for entry in saved["bodies"]:
                index, raw, job_id = entry
                if job_id is None:
                    if available <= 0:
                        turn.deferred.append(entry)
                        continue
                    available -= 1
                resumed.append((index, NewsItem.model_validate(raw)))
            if resumed:
                await queue.put((resumed, []))
        queries = await build_search_queries(crawl, settings, on_error=failures.report)
        with span("workflow.sources"):
            result = await collect_result(
                crawl, transport=None, on_error=failures.report,
                search_queries=queries, on_items=on_items, on_source=source_done, max_items=max_items,
                local_collection=True,
            )
        progress["failed_sources"] = sum(
            1 for row in result.source_results if row.status == "failed")
        collection_done_at = round(perf_counter() - started, 6)
        if turn:
            progress.update(sources_done=len(result.source_results),
                            sources_total=sum(s.enabled for s in crawl.iter_sources()))
        phase("resolve")
        for _ in range(workers):
            await queue.put(None)
        return result

    async def consume():
        nonlocal next_index
        while True:
            job = await queue.get()
            try:
                if job is None:
                    return
                if check_active:
                    await check_active()
                if "first_filter_started_after_seconds" not in timing:
                    timing["first_filter_started_after_seconds"] = round(perf_counter() - started, 6)
                resumed, items = job
                fresh = resumed or []
                for item in items:
                    index = next_index
                    next_index += 1
                    try:
                        validate_public_url(str(item.url))
                    except ValueError as exc:
                        outcomes.append(FilterOutcome(index=index, status="excluded",
                                                       reason="URL 安全校验未通过"))
                        await failures.report(ProcessingError(
                            stage="content", source_id=item.source, error_type="UnsafeURL",
                            reason=str(exc), item_positions=[index + 1], key=f"unsafe:{index}"))
                        continue
                    key = normalize_url(str(item.url))
                    if key in seen_urls:
                        outcomes.append(FilterOutcome(index=index, status="excluded",
                                                       reason="本轮 URL 重复已去重"))
                        continue
                    seen_urls.add(key)
                    fresh.append((index, item))
                if not fresh:
                    continue
                async def deliver(position, item):
                    progress["resolved"] += 1
                    progress["missing"] += int(not item.content.strip())
                    await ready.put((fresh[position], item))

                def defer(position, item, job_id):
                    turn.deferred.append((fresh[position][0], item.model_dump(mode="json"), job_id))

                with span("workflow.bodies") as body_span:
                    body_span.set_attribute("workflow.items", len(fresh))
                    await workflow_bodies(
                        [item for _, item in fresh], session_factory, owner_id, crawl, check_active,
                        on_error=failures.report, allow_server_fallback=False, on_ready=deliver, gate=gate,
                        on_deferred=defer if turn else None,
                        history_min_chars=getattr(crawl, "history_min_content_chars", 1),
                    )
            finally:
                queue.task_done()

    async def resolve_all():
        async with asyncio.TaskGroup() as tasks:
            for _ in range(workers):
                tasks.create_task(consume())
        phase("filter")
        await ready.put(None)

    reporting_done = asyncio.Event()

    def current_progress():
        failed = (sum(o.status == "failed" for o in outcomes)
                  + progress.get("failed_sources", 0))
        return dict(progress, filtered=len(outcomes),
                    kept=sum(o.status == "kept" for o in outcomes), failed=failed)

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

    async def filter_ready():
        nonlocal body_missing, semantic_stats
        while True:
            entry = await ready.get()
            if entry is None:
                return
            batch = [entry]
            # 语义推理允许短暂合批，遇批尾立即处理。
            done = False
            deadline = perf_counter() + (0.025 if topics_mode else 0)
            while len(batch) < 8:
                if not ready.empty():
                    entry = ready.get_nowait()
                elif deadline > perf_counter():
                    try:
                        entry = await asyncio.wait_for(ready.get(), deadline - perf_counter())
                    except TimeoutError:
                        break
                else:
                    break
                if entry is None:
                    done = True
                    break
                batch.append(entry)
            fresh, resolved = zip(*batch)
            timing["filter_batches"] += 1
            body_missing += sum(1 for item in resolved if not item.content.strip())
            if topics_mode:
                inference_start = perf_counter()
                with span("workflow.vector_filter") as inference:
                    inference.set_attribute("workflow.items", len(resolved))
                    ranked, details = await asyncio.to_thread(
                        rank, resolved, owner_id, run_id, groups, settings.keyword.threshold,
                        settings.keyword.exclude, require_body=True, details=True,
                        topic_groups=topic_groups, seen=ranked_seen,
                    )
                timing["vector_seconds"] = timing.get("vector_seconds", 0) + perf_counter() - inference_start
                semantic_stats = semantic_stats or {
                    "considered": 0, "kept": 0, "below_threshold": 0,
                    "duplicate": 0, "excluded_by_keyword": 0, "missing_body": 0,
                }
                for (index, original), (item, tags, block, score), detail in zip(
                        fresh, ranked, details, strict=True):
                    semantic_stats["considered"] += 1
                    if tags:
                        outcome = FilterOutcome(
                            index=index, status="kept",
                            reason=f"相似度 {score:.3f}",
                            tags=[labels[key] for key in tags], summary=block,
                        )
                        semantic_counts["kept"] += 1
                    else:
                        if detail["duplicate"]:
                            reason = "URL 或正文重复已去重"
                            semantic_counts["duplicate"] += 1
                        elif detail["missing_body"]:
                            reason = "未获取正文"
                            semantic_counts["missing_body"] += 1
                        elif detail["exclude_hit"]:
                            reason = "命中排除关键词"
                            semantic_counts["excluded_by_keyword"] += 1
                        else:
                            reason = f"语义未达阈值（最高相似度 {score:.3f}，阈值 {settings.keyword.threshold}）"
                            semantic_counts["below_threshold"] += 1
                        outcome = FilterOutcome(index=index, status="excluded", reason=reason)
                    outcomes.append(outcome)
                    if outcome.status == "kept":
                        await keep_or_enrich(outcome, item)
                semantic_stats.update({key: semantic_counts[key] for key in (
                    "kept", "below_threshold", "duplicate", "excluded_by_keyword", "missing_body")})
            else:
                with span("workflow.keyword_filter") as keyword_span:
                    keyword_span.set_attribute("workflow.items", len(resolved))
                    kw_outcomes = await filter_items(resolved, settings, on_error=failures.report)
                for (index, original), item, kw in zip(fresh, resolved, kw_outcomes, strict=True):
                    outcome = kw.model_copy(update={"index": index})
                    outcomes.append(outcome)
                    if outcome.status == "kept":
                        await keep_or_enrich(outcome, item)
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
        await writer.submit(outcome.index + 1, candidate, outcome)

    writer = await NewsBatchWriter(session_factory, run_id, version, progress=current_progress).start()
    try:
        async with asyncio.TaskGroup() as group:
            producer_task = group.create_task(producer())
            group.create_task(resolve_all())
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
    if turn and (turn.pending or turn.deferred):
        progress.update(current_progress())
        await turn.park(session_factory, run_id, version, progress, dict(
            started=failures.started_at.isoformat(), timing=timing, progress=progress,
            collection=turn.collection, next_index=next_index, seen=list(seen_urls),
            ranked=list(ranked_seen), counts=dict(semantic_counts), semantic=semantic_stats,
            enrich_failed=enrich_failed,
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
    if turn:
        summary["parse_valid_count"] = progress["collected"]
    summary["max_items"] = max_items
    summary["execution"] = timing
    identities = sorted({str(row["news_item_id"]) for row in kept_rows})
    summary["report_ids"] = identities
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
        body_missing if topics_mode else None, max_items,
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


async def collect_and_store(settings=None, *, run_id=None, session_factory=None,
                            transport=None, filter_settings=None):
    """执行整轮处理，只返回任务 ID 和采集结果。"""
    result = await run_pipeline(settings, filter_settings, run_id=run_id,
        session_factory=session_factory, transport=transport)
    return result.run_id, result.collection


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
    started = perf_counter()
    metrics = {"filter_concurrency": workers, "filter_batch_size": batch_size, "filter_batches": 0}
    active = peak = 0

    async def source_ready(source_index, source, items):
        for start in range(0, len(items), batch_size):
            indices = list(range(start, min(start + batch_size, len(items))))
            await queue.put((source_index, source.id, items, indices))

    async def produce():
        result = await collect_result(crawl, transport=transport, on_error=on_error,
                                      search_queries=search_queries, on_source=source_ready,
                                      max_items=max_items)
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
                        [originals[i] for i in indices], settings, on_error=report)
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
    return {
        "funnel": funnel,
        "stages": dict(error_stages),
        "failure_count": len(failures),
        "failures": failures,
        "not_kept_reasons": dict(Counter(outcome.reason for outcome in outcomes
                                          if outcome.status != "kept")),
    }


def build_run_result(run_id, collected, outcomes, accepted, summary, enrichment_summary,
                     errors, error_store_failed):
    summary["report_ids"] = sorted({o.identity for o in outcomes if o.status=="kept" and o.identity})
    summary.update(enrichment_summary)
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
