"""按信息缺口补采；候选暂存 Redis，实际交付证据保存到分析会话。"""
from uuid import uuid5

from sqlalchemy import select

from config.crawl_settings import CrawlSettings
from src.news.collect import collect_result
from src.news.filter import FilterOutcome
from src.news.enrich import item_identity
from src.db.candidate_cache import CandidateCache, CandidateBatch


class SupplementaryCollection:
    def __init__(self, store, *, transport=None):
        self.store, self.transport = store, transport

    def settings(self):
        # 业务来源沿用快照；请求头凭据不持久化，执行时从服务器安全配置读取。
        crawl = CrawlSettings.model_validate(self.store.snapshot["collection"])
        if self.store.owner_id is not None:
            crawl = crawl.model_copy(update={"platforms": crawl.platforms.model_copy(update={"enabled": False})})
        current = CrawlSettings.load()
        return crawl.model_copy(update={"newsnow": crawl.newsnow.model_copy(
            update={"headers": current.newsnow.headers})})

    def catalog(self):
        return {"items": [{"source_id": source.id, "name": source.name,
            "supports_search": bool(getattr(source, "needs_query", False))}
            for source in self.settings().iter_sources() if source.enabled]}

    async def collect(self, args, context):
        if not context or not context.idempotency_key:
            raise ValueError("缺少采集幂等上下文")
        store = self.store
        run_id = uuid5(store.session_id, "collection:" + context.idempotency_key)
        cache = CandidateCache(store.session_id)
        batches = await cache.batches()
        if context.idempotency_key in batches:
            batch = batches[context.idempotency_key]
            await store.retain_candidate_evidence(batch.items[:20])
            return batch.output
        async with store.transaction() as session:
            # 在发出网络请求前，计算已领取的补采操作；同参数重试不重复消耗额度。
            from src.db.tables import analysis_tool_calls
            keys = (await session.execute(select(analysis_tool_calls.c.idempotency_key).where(
                analysis_tool_calls.c.session_id == store.session_id,
                analysis_tool_calls.c.name == "collect_news", analysis_tool_calls.c.attempts > 0))).scalars().all()
            if len(set(keys)) > store.limits.get("max_collection_calls", 3) or store.limits.get("max_collection_calls", 3) == 0:
                raise ValueError("补充采集次数预算已耗尽")
        crawl = self.settings()
        selected = set(args.source_ids)
        allowed = {source.id for source in crawl.iter_sources() if source.enabled}
        if not selected <= allowed:
            raise ValueError("来源不存在或未启用")
        def sources(values):
            return [source.model_copy(update={"enabled": source.enabled and source.id in selected,
                "limit": min(args.limit, source.limit)}) for source in values]
        crawl = crawl.model_copy(update={
            "newsnow": crawl.newsnow.model_copy(update={"sources": sources(crawl.newsnow.sources)}),
            "RAJ": crawl.RAJ.model_copy(update={"feeds": sources(crawl.RAJ.feeds)}),
            "platforms": crawl.platforms.model_copy(update={"sources": sources(crawl.platforms.sources)})})
        queries = {source.id: [args.query] for source in crawl.iter_sources()
                   if source.enabled and getattr(source, "needs_query", False)}
        result = await collect_result(crawl, transport=self.transport, search_queries=queries)
        items = result.items
        outcomes = [FilterOutcome(index=i, status="kept" if args.query.casefold() in
            "\n".join((item.title, item.source_excerpt, item.content)).casefold() else "excluded",
            reason="Agent 补采关键词筛选") for i, item in enumerate(items)]
        accepted = [item for item, outcome in zip(items, outcomes) if outcome.status == "kept"]
        output = {"collection_run_id": str(run_id), "query": args.query,
            "items": [{"news_item_id": str(item_identity(item, store.owner_id)), "url": str(item.url),
                "title": item.title[:1000], "source_excerpt": item.source_excerpt[:500],
                "content": item.content[:1500]} for item in accepted[:20]],
            "failures": [{"source_id": failure.source_id, "error_type": failure.error_type}
                         for failure in result.failures],
            "scope": "已配置来源的补充采集；未采集到不代表全网没有相关信息"}
        async with store.transaction():
            pass  # 写入缓存前先检查父任务执行权，正式提交时仍会再次检查。
        batch = await cache.put(context.idempotency_key, CandidateBatch(items=accepted, output=output))
        await store.retain_candidate_evidence(batch.items[:20])
        return batch.output
