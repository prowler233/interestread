"""连接服务器模型目录、用户凭据和既有任务执行机制。"""
from sqlalchemy import select
from src.llm.settings import load_llm_settings
from src.llm.client import AISettings
from src.db.tables import processing_runs
from src.accounts.credentials import CredentialUnavailable, read_credential, list_credentials


async def configure_analysis(sessions, owner_id, analysis, *, provider=None, model=None):
    """新任务冻结模型与协议指纹，不保存 Key 或用户身份。"""
    if "ai" not in analysis:
        return analysis
    result = dict(analysis)
    ai = AISettings(**analysis["ai"])
    if ai.provider == "codex":
        if owner_id is not None:
            raise ValueError("个人任务不能使用服务器 Codex 登录态")
        if provider or model:
            raise ValueError("Codex 模式不接受远程模型选择")
        return result
    from src.accounts.auth import get_preferences
    preferences = await get_preferences(sessions, owner_id) if owner_id is not None else None
    if not provider and not model and preferences and preferences.analysis_provider:
        provider, model = preferences.analysis_provider, preferences.analysis_model
    catalog = load_llm_settings()
    chosen_provider, chosen_models = provider or ai.provider, [model] if model else ai.models
    if provider and not model:
        raise ValueError("选择服务商时必须同时选择模型")
    if not chosen_models:
        raise ValueError("服务器尚未选择分析模型")
    targets = [catalog.target(chosen_provider, name) for name in chosen_models]
    if owner_id is None:
        raise CredentialUnavailable("远程 AI 分析需要登录账户并配置个人分析 Key")
    await read_credential(sessions, owner_id, "analysis", chosen_provider)
    result["ai"] = ai.model_copy(update={"provider": chosen_provider, "models": chosen_models,
        "interface_protocol": "unified_v1", "targets": targets}).model_dump(mode="json", exclude={"url", "api_key"})
    result["credential_protocol"] = "user_keys_v1"
    search, available = catalog.search, False
    search_provider = None
    if search.enabled and owner_id is not None and preferences.search_enabled:
        from src.accounts.auth import get_preferences
        from src.news.search_selection import select_search_provider
        preferences = await get_preferences(sessions, owner_id)
        configured = {key.provider for key in await list_credentials(sessions, owner_id) if key.purpose == 'search'}
        search_provider = select_search_provider(search.providers, search.provider, configured, preferences.search_provider)
        try:
            if search_provider:
                await read_credential(sessions, owner_id, "search", search_provider)
                available = True
        except CredentialUnavailable:
            if preferences.search_provider is not None:
                raise
            pass
    result["provider_search"] = {"provider": search_provider} if available else None
    result["content_fetch"] = {"protocol": "content_v2", "public_provider": search_provider if available and search_provider == "deepseek" else None}
    return result


async def execution_settings(sessions, run_id, frozen):
    """执行归属只能来自数据库父任务。"""
    async with sessions() as session:
        owner_id = (await session.execute(select(processing_runs.c.owner_id).where(
            processing_runs.c.id == run_id))).scalar_one()
    ai = AISettings(**frozen)
    if ai.provider == "codex":
        if owner_id is not None:
            raise ValueError("个人任务不能使用服务器 Codex 登录态")
        return ai
    if ai.interface_protocol == "unified_v1":
        catalog = load_llm_settings()
        if len(ai.targets) != len(ai.models):
            raise ValueError("模型快照缺少协议目标")
        for target, model in zip(ai.targets, ai.models):
            if target["provider"] != ai.provider or target["model"] != model:
                raise ValueError("模型快照与执行目标不一致")
            catalog.resolve(target)
    if owner_id is None:
        raise CredentialUnavailable("远程 AI 分析需要个人账户凭据；旧系统任务不能继续使用全局 Key")
    if ai.interface_protocol != "unified_v1":
        raise ValueError("旧个人任务请按当前模型目录和个人凭据新建，不更改原任务快照")
    key = await read_credential(sessions, owner_id, "analysis", ai.provider)
    return ai.model_copy(update={"api_key": key})


def model_catalog():
    from src.news.search_adapters import search_adapter
    catalog = load_llm_settings()
    return {"providers": [{"provider": name, "models": p.models, "protocol": p.protocol, "output_mode": p.output_mode}
                         for name, p in catalog.providers.items() if p.enabled],
            "search": {**catalog.search.model_dump(), "protocol": search_adapter(catalog.search.provider).protocol,
                "providers": [{"provider": provider, "name": search_adapter(provider).name,
                    "protocol": search_adapter(provider).protocol, "documentation": search_adapter(provider).documentation}
                    for provider in catalog.search.providers if catalog.search.enabled]}}


async def execution_key(sessions, run_id, frozen):
    """每次请求重新检查父任务归属、服务器授权及个人凭据。"""
    return (await execution_settings(sessions, run_id, frozen)).api_key
