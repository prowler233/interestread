"""使用本人独立搜索凭据调用官方搜索接口，结果沿用候选证据机制。"""
import json

import httpx
from pydantic import ValidationError
from src.news.search_adapters import ADAPTERS, search_adapter, SearchHit, SearchResponse

from src.analysis.candidate_cache import CandidateBatch, CandidateCache
from src.db.database import now
from src.news.identity import item_identity
from src.news.models import NewsItem
from src.sources.collection import check_collection_budget

SEARCH_ENDPOINT = "https://api.deepseek.com/v1/tools/search"
TAVILY_ENDPOINT = "https://api.tavily.com/search"
FETCH_ENDPOINT = "https://api.deepseek.com/v1/tools/fetch"



async def resolve_search_connection(store):
    """普通用户搜索只读取独立搜索凭据；分析模型与 Key 均不参与选择。"""
    from src.llm.settings import load_llm_settings
    from src.llm.client import ProviderConnection
    from src.accounts.credentials import read_credential, CredentialUnavailable
    catalog = load_llm_settings()
    if not catalog.search.enabled:
        raise ValueError("服务器已关闭搜索服务")
    if not hasattr(store, "sessions") or not hasattr(store, "run_id"):
        raise CredentialUnavailable("搜索需要可核对归属的用户任务")
    from sqlalchemy import select
    from src.db.tables import processing_runs
    async with store.sessions() as session:
        owner_id = (await session.execute(select(processing_runs.c.owner_id).where(
            processing_runs.c.id == store.run_id))).scalar_one()
    if owner_id is None:
        raise CredentialUnavailable("搜索需要用户账户的独立搜索 Key")
    provider = (store.snapshot.get('provider_search') or {}).get('provider') or catalog.search.provider
    if not catalog.search.supports(provider):
        raise ValueError("此搜索服务商已停用，请选择其他搜索服务")
    key = await read_credential(store.sessions, owner_id, "search", provider)
    return ProviderConnection(url=search_adapter(provider).endpoint, api_key=key)


async def request_provider(store, endpoint, payload, *, transport=None):
    """固定服务地址、有界响应与未知费用记录供搜索和正文补取共用。"""
    if not any(endpoint in adapter.endpoints for adapter in ADAPTERS.values()):
        raise ValueError("服务接口未授权")
    connection = await resolve_search_connection(store)
    adapter = next((adapter for adapter in ADAPTERS.values() if adapter.endpoint == str(connection.url)), None)
    allowed = adapter.endpoints if adapter else ()
    if endpoint not in allowed:
        raise ValueError("搜索服务配置已变化，请新建任务后重试")
    await store.mark_external_cost_unknown()
    async with httpx.AsyncClient(timeout=store.limits.get("collection_timeout", 120),
                                transport=transport, follow_redirects=False) as client:
        method = adapter.method if endpoint == adapter.endpoint else 'POST'
        arguments = {'params': payload} if method == 'GET' else {'json': payload}
        async with client.stream(method, endpoint, **arguments,
            headers=adapter.headers(connection.api_key.get_secret_value())) as response:
            response.raise_for_status()
            body = bytearray()
            async for chunk in response.aiter_bytes():
                body.extend(chunk)
                if len(body) > 5_000_000:
                    raise ValueError("服务商响应超过大小限制")
    return json.loads(body)


class ProviderWebSearch:
    def __init__(self, store, *, transport=None):
        self.store, self.transport = store, transport

    async def search(self, args, context):
        store = self.store
        if not context or not context.idempotency_key or (store.snapshot.get("provider_search") or {}).get("provider") not in ADAPTERS:
            raise ValueError("当前任务未授权服务商搜索")
        if store.limits.get("cost_budget_usd") is not None:
            raise ValueError("服务商搜索缺少按次费用结算，固定费用预算任务暂不开放")
        if store.limits.get("max_collection_calls", 3) == 0:
            raise ValueError("补充采集次数预算已耗尽")
        await resolve_search_connection(store)
        cache = CandidateCache(store.session_id)
        batches = await cache.batches()
        if context.idempotency_key in batches:
            batch = batches[context.idempotency_key]
            await store.retain_candidate_evidence(batch.items)
            return batch.output
        await check_collection_budget(store)
        result_limit = min(args.limit, store.limits.get("candidate_batch_size", 20))
        provider = store.snapshot["provider_search"]["provider"]
        adapter = search_adapter(provider)
        request = adapter.request(args.query, result_limit,
            need_content=not bool((store.snapshot.get("content_fetch") or {}).get("public_provider")))
        reply = adapter.response(await request_provider(store, request.endpoint, request.payload, transport=self.transport))
        items, skipped, seen = [], 0, set()
        observed_at = now()
        for raw in reply.results[:result_limit]:
            try:
                hit = adapter.hit(raw)
                if hit.url.username or hit.url.password:
                    raise ValueError("搜索结果链接包含凭据")
                item = NewsItem(channel="web", source=provider + "-web", title=hit.title, url=hit.url,
                    source_excerpt=hit.snippet, content=hit.content, published_at=hit.date, observed_at=observed_at)
            except (ValidationError, ValueError):
                skipped += 1
                continue
            identity = str(item_identity(item, store.owner_id))
            if identity not in seen:
                seen.add(identity)
                items.append(item)
        output = {"provider": provider, "retrieval_scope": "public_web", "query": args.query, "items": [{
            "news_item_id": str(item_identity(item, store.owner_id)), "url": str(item.url), "title": item.title[:1000],
            "source_excerpt": item.source_excerpt[:1000], "content": item.content[:3000], "source_id": item.source,
            "channel": item.channel, "published_at": item.published_at.isoformat() if item.published_at else None,
            **({} if store.snapshot.get("content_output_protocol") == "content_only_v1"
               else {"content_available": bool(item.content)})} for item in items],
            "skipped_count": skipped, "billing": {"basis": "per_request", "cost_usd": None},
            "scope": provider + " 全网搜索；摘要由搜索服务提供，未经原网页独立核验；正文可能缺失或截断，不能把摘要当作已核验全文。"}
        async with store.transaction():
            pass
        batch = await cache.put(context.idempotency_key, CandidateBatch(items=items, output=output))
        await store.retain_candidate_evidence(batch.items)
        return batch.output
