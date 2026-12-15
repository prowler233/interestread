"""资讯提取服务。串起采集、解析、筛选、补字段、汇总和最终提交。

负责领取和续期执行权，遇到中断整轮的异常时标注阶段并上报。"""
import asyncio
from src.tracing import log_event, span
import logging
import re
from collections import Counter
from contextlib import AsyncExitStack
from time import perf_counter
from uuid import uuid4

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

logger = logging.getLogger(__name__)


class RunStorageError(RuntimeError):
    pass


class _PendingSequencer:
    """按配置来源顺序分配稳定的全局观察位置，再交给独立写库队列。"""

    def __init__(self, writer: NewsBatchWriter, source_count: int):
        from collections import deque
        self.writer = writer
        self.source_count = source_count
        self.arrivals = {}
        self.deque = deque
        self.done = set()
        self.next_source = 0
        self.next_position = 1
        self.buffered = 0
        self.max_buffered = writer.queue.maxsize + 200
        self.error = None
        self.cond = asyncio.Condition()
        self.task = asyncio.create_task(self._run())

    async def push(self, index, items):
        if not items:
            return
        async with self.cond:
            self.arrivals.setdefault(index, self.deque()).extend(items)
            self.buffered += len(items)
            self.cond.notify_all()
            while self.buffered > self.max_buffered and self.error is None:
                await self.cond.wait()
        if self.error is not None:
            raise self.error

    async def source_done(self, index):
        async with self.cond:
            self.done.add(index)
            self.cond.notify_all()

    async def _run(self):
        try:
            while True:
                async with self.cond:
                    while True:
                        if self.next_source >= self.source_count:
                            return
                        arrivals = self.arrivals.get(self.next_source)
                        if self.next_source in self.done and not arrivals:
                            self.next_source += 1
                            continue
                        if arrivals:
                            item = arrivals.popleft()
                            self.buffered -= 1
                            position = self.next_position
                            self.next_position += 1
                            self.cond.notify_all()
                            break
                        await self.cond.wait()
                await self.writer.submit(position, item)
        except BaseException as exc:
            self.error = exc
            async with self.cond:
                self.cond.notify_all()
            raise

    async def finish(self):
        try:
            await self.task
        except BaseException as exc:
            self.error = exc
            raise

    async def abort(self):
        if not self.task.done():
            self.task.cancel()
        try:
            await self.task
        except (asyncio.CancelledError, Exception):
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
        return {"execution": selection, "analysis": analysis}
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
                       session_factory=None, transport=None, enrich=None, prepared_snapshot=None):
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
        pending_writer = await NewsBatchWriter(session_factory, run_id, version).start()
        try:
            with span("workflow.collect_filter"), local_execution(session_factory, run_id, version, "workflow"):
                collected, outcomes, timing = await select_news(
                    crawl, settings, transport=transport, on_error=failures.report,
                    check_active=check_active, pending_writer=pending_writer,
                    max_items=max_items,
                )
            stage = "store"
            await pending_writer.close()
            pending_writer = None
        except PendingWriteError:
            stage = "store"
            raise
        finally:
            if pending_writer is not None:
                await pending_writer.abort()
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
                    on_error=failures.report,
                )
            body_missing = sum(1 for item in items if not item.content.strip())
            groups = {str(s.id):s.keywords for t in settings.keyword.topics for s in t.sections}
            labels = {str(s.id):f"{t.title} / {s.title}" for t in settings.keyword.topics for s in t.sections}
            ranked, semantic_details = await asyncio.to_thread(
                rank, items, owner_id, run_id, groups,
                settings.keyword.threshold, settings.keyword.exclude,
                require_body=True, details=True,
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
        raise
    finally:
        await cleanup.aclose()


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
                             transport=None, on_error=None, check_active=None,
                             pending_writer=None, max_items=None):
    # 关键词计算很轻，单消费者足够，同时保留与采集重叠执行的有界队列。
    workers = 1
    queue = asyncio.Queue(maxsize=workers * 2)
    batch_size = 64
    by_source = {}
    started = perf_counter()
    metrics = {"filter_concurrency": workers, "filter_batch_size": batch_size, "filter_batches": 0}
    active = peak = 0
    sequencer = None
    if pending_writer is not None:
        source_count = sum(1 for source in crawl.iter_sources() if source.enabled)
        sequencer = _PendingSequencer(pending_writer, source_count)

    async def source_ready(source_index, source, items):
        if sequencer is not None:
            await sequencer.source_done(source_index)
        for start in range(0, len(items), batch_size):
            indices = list(range(start, min(start + batch_size, len(items))))
            await queue.put((source_index, source.id, items, indices))

    async def items_ready(source_index, source, items):
        if sequencer is not None:
            await sequencer.push(source_index, items)

    async def produce():
        result = await collect_result(crawl, transport=transport, on_error=on_error,
                                      search_queries=search_queries, on_source=source_ready,
                                      on_items=items_ready, max_items=max_items)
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

    try:
        async with asyncio.TaskGroup() as group:
            producer = group.create_task(produce())
            for _ in range(workers):
                group.create_task(consume())
            collected = await producer
            if sequencer is not None:
                await sequencer.finish()
                await pending_writer.flush()
    except BaseException:
        if sequencer is not None:
            await sequencer.abort()
        raise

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
                      pending_writer=None, max_items=None):
    queries = await build_search_queries(crawl, settings, on_error=on_error)
    return await _collect_and_filter(
        crawl, settings, search_queries=queries, transport=transport,
        on_error=on_error, check_active=check_active, pending_writer=pending_writer,
        max_items=max_items)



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
            "valid": len(collection.items),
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
