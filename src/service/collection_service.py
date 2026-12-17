"""按信息缺口补采；候选暂存 Redis，实际交付证据保存到分析会话。"""
from uuid import uuid5

from sqlalchemy import select

from config.crawl_settings import CrawlSettings
from src.news.collect import collect_result
from src.news.enrich import item_identity
from src.db.candidate_cache import CandidateCache, CandidateBatch
from src.service.source_service import collection_capabilities, executable_crawl, snapshot_crawl


async def check_collection_budget(store):
    """刷新、平台搜索、服务商搜索及正文补取共用父任务补采配额。"""
    async with store.transaction() as session:
        from src.service.investigation_policy import require_external_access
        require_external_access(store)
        from src.db.tables import analysis_tool_calls
        keys = (await session.execute(select(analysis_tool_calls.c.idempotency_key).where(
            analysis_tool_calls.c.session_id == store.session_id,
            analysis_tool_calls.c.name.in_(("collect_news", "refresh_sources", "search_sources", "web_search", "fetch_news_content")),
            analysis_tool_calls.c.attempts > 0))).scalars().all()
        if len(set(keys)) > store.limits.get("max_collection_calls", 3) or store.limits.get("max_collection_calls", 3) == 0:
            raise ValueError("补充采集次数预算已耗尽")


class SupplementaryCollection:
    def __init__(self, store, *, transport=None):
        self.store, self.transport = store, transport

    def settings(self, personal=None):
        # 业务来源沿用快照；请求头凭据不持久化，执行时从服务器安全配置读取。
        from src.service.personal_source_service import merge_directory
        current = merge_directory(CrawlSettings.load(), personal)
        return executable_crawl(self.store.snapshot["collection"], current, self.store.owner_id)

    def capabilities(self):
        """工具协议按任务快照稳定生成；执行时再核对当前配置，保证恢复可复用决定。"""
        return collection_capabilities(snapshot_crawl(self.store.snapshot["collection"], self.store.owner_id))

    async def live_settings(self):
        from src.service.personal_source_service import directory
        store = self.store
        personal = await directory(store.sessions, store.owner_id) if store.owner_id and hasattr(store, "sessions") else None
        return self.settings(personal)

    async def live_catalog(self):
        return {"items": [item.model_dump() for item in collection_capabilities(await self.live_settings())]}

    def catalog(self):
        return {"items": [capability.model_dump() for capability in collection_capabilities(self.settings())]}

    async def collect(self, args, context):
        """原任务协议：保留历史关键词筛选语义，以支持已保存工具调用的恢复。"""
        return await self._collect(args, context, operation="legacy", query=args.query)

    async def refresh(self, args, context):
        return await self._collect(args, context, operation="refresh", query=args.keyword)

    async def search(self, args, context):
        return await self._collect(args, context, operation="search", query=args.query)

    async def _collect(self, args, context, *, operation, query):
        if not context or not context.idempotency_key:
            raise ValueError("缺少采集幂等上下文")
        store = self.store
        batch_size = store.limits.get("candidate_batch_size", 20)
        if store.limits.get("max_collection_calls", 3) == 0:
            raise ValueError("补充采集次数预算已耗尽")
        crawl = await self.live_settings()
        selected = set(args.source_ids)
        allowed = {source.id for source in crawl.iter_sources() if source.enabled}
        if not selected <= allowed:
            raise ValueError("来源已关闭、未授权或已变更；请查询当前可用来源")
        for source in crawl.iter_sources():
            if source.id not in selected:
                continue
            searchable = bool(getattr(source, "needs_query", False))
            if operation == "search" and (not searchable or not query or not query.strip()):
                raise ValueError("该来源不支持原生搜索，或缺少有效查询词")
            if operation == "refresh" and searchable:
                raise ValueError("搜索来源需要通过 search_sources 提供查询词")
        run_id = uuid5(store.session_id, "collection:" + context.idempotency_key)
        cache = CandidateCache(store.session_id)
        batches = await cache.batches()
        if context.idempotency_key in batches:
            batch = batches[context.idempotency_key]
            await store.retain_candidate_evidence(batch.items[:batch_size])
            return batch.output
        await check_collection_budget(store)
        def sources(values):
            return [source.model_copy(update={"enabled": source.enabled and source.id in selected,
                "limit": min(args.limit, source.limit)}) for source in values]
        crawl = crawl.model_copy(update={
            "newsnow": crawl.newsnow.model_copy(update={"sources": sources(crawl.newsnow.sources)}),
            "RAJ": crawl.RAJ.model_copy(update={"feeds": sources(crawl.RAJ.feeds)}),
            "platforms": crawl.platforms.model_copy(update={"sources": sources(crawl.platforms.sources)})})
        queries = {source.id: [query] for source in crawl.iter_sources()
                   if source.enabled and getattr(source, "needs_query", False)}
        from contextlib import nullcontext
        from src.service.device_service import local_execution
        from src.news import collect as collect_module
        # 测试或旧调用显式替换 collect_result 时保留服务器注入通道；生产用户任务一律本机采集。
        collect_patched = collect_result is not collect_module.collect_result
        local_http = store.owner_id is not None and self.transport is None and not collect_patched
        execution = (local_execution(store.sessions, store.run_id, store.version,
                                     context.idempotency_key)
                     if local_http or any(key.startswith("device-") for key in selected)
                     else nullcontext())
        with execution:
            result = await collect_result(
                crawl, transport=self.transport, search_queries=queries,
                local_collection=local_http,
            )
        items = accepted = result.items
        if not store.snapshot.get("semantic_v1") and store.snapshot.get("tool_result_protocol") != "direct_v1":
            accepted = [item for item in items if operation == "search" or query is None or query.casefold() in
                        " ".join((item.title,item.source_excerpt,item.content)).casefold()]
        output = {"collection_run_id": str(run_id), "operation": operation,
            "retrieval_scope": "platform_native" if operation == "search" else
                               "source_refresh" if operation == "refresh" else "configured_sources",
            ("keyword" if operation == "refresh" else "query"): query,
            "items": [{"news_item_id": str(item_identity(item, store.owner_id)), "url": str(item.url),
                "title": item.title[:1000], "source_excerpt": item.source_excerpt[:500],
                "content": item.content[:1500], "source_id": item.source, "channel": item.channel,
                "published_at": item.published_at.isoformat() if item.published_at else None,
                "rank": item.rank} for item in accepted[:batch_size]],
            "statistics": {"fetched_count": len(items), "matched_count": len(accepted),
                           "returned_count": min(len(accepted), batch_size)},
            "has_more": len(accepted) > batch_size,
            "source_results": [source.model_dump(mode="json") for source in result.source_results],
            "failures": [{"source_id": failure.source_id, "error_type": failure.error_type}
                         for failure in result.failures],
            "scope": ("所选平台的原生搜索结果，只覆盖命令实际返回的数据；不保证评论或登录内容可读，不能推断平台整体观点或全网覆盖"
                      if operation == "search" else "已配置来源的补充采集；未采集到不代表全网没有相关信息")}
        async with store.transaction():
            pass  # 写入缓存前先检查父任务执行权，正式提交时仍会再次检查。
        batch = await cache.put(context.idempotency_key, CandidateBatch(items=accepted, output=output))
        await store.retain_candidate_evidence(batch.items[:batch_size])
        return batch.output
