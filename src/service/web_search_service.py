"""使用本人独立搜索凭据调用官方搜索接口，结果沿用候选证据机制。"""
import json

import httpx
from pydantic import AwareDatetime, BaseModel, Field, HttpUrl, ValidationError

from src.db.candidate_cache import CandidateBatch, CandidateCache
from src.db.database import now
from src.news.enrich import item_identity
from src.news.parse import NewsItem
from src.service.collection_service import check_collection_budget

SEARCH_ENDPOINT = "https://api.deepseek.com/v1/tools/search"
FETCH_ENDPOINT = "https://api.deepseek.com/v1/tools/fetch"



async def resolve_search_connection(store):
    """普通用户搜索只读取独立搜索凭据；分析模型与 Key 均不参与选择。"""
    from config.llm_settings import load_llm_settings
    from src.ai_client import ProviderConnection
    from src.service.credential_service import read_credential, CredentialUnavailable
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
    key = await read_credential(store.sessions, owner_id, "search", catalog.search.provider)
    return ProviderConnection(url=SEARCH_ENDPOINT, api_key=key)


async def request_provider(store, endpoint, payload, *, transport=None):
    """固定服务地址、有界响应与未知费用记录供搜索和正文补取共用。"""
    if endpoint not in (SEARCH_ENDPOINT, FETCH_ENDPOINT):
        raise ValueError("服务接口未授权")
    connection = await resolve_search_connection(store)
    await store.mark_external_cost_unknown()
    async with httpx.AsyncClient(timeout=store.limits.get("collection_timeout", 120),
                                transport=transport, follow_redirects=False) as client:
        async with client.stream("POST", endpoint, json=payload,
            headers={"Authorization": "Bearer " + connection.api_key.get_secret_value()}) as response:
            response.raise_for_status()
            body = bytearray()
            async for chunk in response.aiter_bytes():
                body.extend(chunk)
                if len(body) > 5_000_000:
                    raise ValueError("服务商响应超过大小限制")
    return json.loads(body)


class SearchHit(BaseModel):
    title: str = Field(min_length=1)
    url: HttpUrl
    snippet: str = ""
    content: str = ""
    date: AwareDatetime | None = None


class SearchResponse(BaseModel):
    results: list[dict]


class ProviderWebSearch:
    def __init__(self, store, *, transport=None):
        self.store, self.transport = store, transport

    async def search(self, args, context):
        store = self.store
        if not context or not context.idempotency_key or store.snapshot.get("provider_search") != {"provider": "deepseek"}:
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
        payload = {"query": args.query, "count": result_limit, "need_content": not bool(store.snapshot.get("content_fetch"))}
        reply = SearchResponse.model_validate(await request_provider(store, SEARCH_ENDPOINT, payload, transport=self.transport))
        items, skipped, seen = [], 0, set()
        observed_at = now()
        for raw in reply.results[:result_limit]:
            try:
                hit = SearchHit.model_validate(raw)
                if hit.url.username or hit.url.password:
                    raise ValueError("搜索结果链接包含凭据")
                item = NewsItem(channel="web", source="deepseek-web", title=hit.title, url=hit.url,
                    source_excerpt=hit.snippet, content=hit.content, published_at=hit.date, observed_at=observed_at)
            except (ValidationError, ValueError):
                skipped += 1
                continue
            identity = str(item_identity(item, store.owner_id))
            if identity not in seen:
                seen.add(identity)
                items.append(item)
        from src.news.semantic import candidates
        items, excerpts = await candidates(store,items,args.query)
        output = {"provider": "deepseek", "retrieval_scope": "public_web", "query": args.query, "items": [{
            "news_item_id": str(item_identity(item, store.owner_id)), "url": str(item.url), "title": item.title[:1000],
            "source_excerpt": item.source_excerpt[:1000], "content": excerpts.get(str(item.url),item.content[:3000]) if item.content else "", "source_id": item.source,
            "channel": item.channel, "published_at": item.published_at.isoformat() if item.published_at else None,
            **({} if store.snapshot.get("content_output_protocol") == "content_only_v1"
               else {"content_available": bool(item.content)})} for item in items],
            "skipped_count": skipped, "billing": {"basis": "per_request", "cost_usd": None},
            "scope": "DeepSeek 全网搜索；摘要由搜索服务提供，未经原网页独立核验；正文可能缺失或截断，不能把摘要当作已核验全文。"}
        async with store.transaction():
            pass
        batch = await cache.put(context.idempotency_key, CandidateBatch(items=items, output=output))
        await store.retain_candidate_evidence(batch.items)
        return batch.output
