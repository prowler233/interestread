"""设置归属、实际生效值及开发期从当前配置初始化账户。"""
import asyncio
from datetime import timedelta
from uuid import uuid4

from src.db.mysql import insert
from yaml import YAMLError

from src.analysis.settings import load_agent_settings
from src.sources.settings import CrawlSettings
from src.workflow.settings import FilterSystemSettings
from src.db.database import now
from src.db.tables import user_preferences, users
from src.contracts.schemas import SettingsSource, UserRead, UserSettingsRead
from src.accounts.auth import UsernameTaken, get_preferences, hash_password, neutral_preferences, resolve_preferences
from src.sources.catalog import authorized_crawl


class SettingsUnavailable(ValueError):
    """系统设置当前不可读取或未通过校验。"""


LOCATIONS = [
    {"key": "default_task_type, source_ids, keyword, notification_email", "scope": "user", "storage": "MySQL user_preferences",
     "edit_via": "PUT /api/me/preferences；整体替换，null 清除个人覆盖"},
    {"key": "source_catalog, source_enabled, collection_limits", "scope": "server", "storage": "config/crawl.yaml",
     "edit_via": "部署者修改服务端文件或 CRAWL_* 环境变量；用户选择来源不改变目录和授权"},
    {"key": "search_limits, keyword_min_coverage, keyword_min_score", "scope": "server", "storage": "config/filter.yaml",
     "edit_via": "部署者设置查询拆分限制和关键词相关性门槛"},
    {"key": "model, agent_limits, prompts", "scope": "server", "storage": "config/agent.yaml, config/prompts/",
     "edit_via": "部署者修改服务端策略；不接受个人设置覆盖预算上限和提示词"},
    {"key": "analysis_credentials, search_credentials", "scope": "user", "storage": "MySQL user_credentials（加密）",
     "edit_via": "PUT/DELETE /api/me/credentials/{purpose}/{provider}；分析与搜索独立，不回退服务器 Key"},
    {"key": "provider_protocols, allowed_models", "scope": "server", "storage": "config/llm.yaml",
     "edit_via": "部署者维护协议、端点和模型白名单；不存在时采用 llm.example.yaml"},
    {"key": "encryption_key, database, redis, registration, dispatch", "scope": "server", "storage": ".env / 环境变量",
     "edit_via": "部署者修改并按部署方式重启相应进程；这里只保存服务连接和加密主密钥，个人 AI Key 仅在用户凭据表"},
    {"key": "platform_login, worker_identity", "scope": "device", "storage": "所属设备的本地安全存储",
     "edit_via": "个人设备通过 Local Worker 同步只读能力；用户账户不能使用服务器 OpenCLI 登录态"},
]


def build_user_settings(preferences, owner_id, personal=None):
    crawl, filter_settings = CrawlSettings.load(), FilterSystemSettings.load()
    from src.sources.feeds import (
        merge_directory, device_source, is_opencli_search_capability, usable_keys,
    )
    static = crawl.platforms.sources if personal is not None else []
    feeds, devices = personal if personal is not None else ([], [])
    merged = merge_directory(crawl, personal)
    defaults = neutral_preferences()
    saved = preferences.model_dump(mode="json", exclude_none=True)
    effective = resolve_preferences(preferences)
    allowed_ids = {source.id for source in authorized_crawl(merged, owner_id).iter_sources() if source.enabled}
    selected = set(effective.source_ids or [])
    channels = {"newsnow": "newsnow", "RAJ": "feed", "platforms": "opencli"}
    # 统一展示目录：设备能力即使离线、未登录或未授权也保留在来源列表，由 available 控制置灰。
    device_meta = {}
    for device in devices:
        for key in device["capabilities"] or []:
            if is_opencli_search_capability(key):
                device_meta[device_source(device, key).id] = (device, key)
    sources = []
    for source in [*merged.iter_sources(), *(s.model_copy(update={"enabled": False}) for s in static)]:
        if source.id in device_meta:
            continue
        authorized = source.adapter != "platforms" or source.id.startswith("device-")
        reason = ("device_authorization_required"
                  if source.adapter == "platforms" and not source.id.startswith("device-")
                  else "disabled_by_server" if source.id not in allowed_ids else None)
        sources.append(SettingsSource(
            id=source.id, name=source.name, channel=channels[source.adapter],
            enabled=source.enabled, authorized=authorized, selected=source.id in selected,
            unavailable_reason=reason,
            available=bool(source.enabled and authorized and reason is None),
        ))
    stamp = now()
    for sid, (device, key) in device_meta.items():
        authorized = key in (device["authorized"] or [])
        status = device["login_status"].get(key, "unknown")
        errors = (device.get("connection_diagnostics") or {}).get("current", {})
        if not merged.enabled or not merged.platforms.enabled:
            reason = "disabled_by_server"
        elif key in usable_keys(device) and authorized:
            reason = None
        elif not device["seen_at"] or device["seen_at"] < stamp - timedelta(minutes=2):
            reason = "connection_failed"
        elif status == "not_logged_in" or errors.get(key) == "login_required":
            reason = "not_logged_in"
        elif status == "unknown":
            reason = "login_unknown"
        elif status == "error":
            reason = "login_error"
        else:
            reason = "connection_failed"
        failure = "login_required" if reason == "not_logged_in" else None
        if reason == "connection_failed":
            if not device["seen_at"] or device["seen_at"] < stamp - timedelta(minutes=2):
                failure = "heartbeat_expired"
            elif not authorized:
                failure = "legacy_authorization_missing"
            elif device["checked_at"] and device["checked_at"] < stamp - timedelta(minutes=15):
                failure = "login_status_expired"
            else:
                failure = errors.get(key) or errors.get("auth") or errors.get("bridge") or errors.get("catalog") or "status_unknown"
        enabled = bool(merged.enabled and merged.platforms.enabled)
        sources.append(SettingsSource(
            id=sid, name=key, channel="opencli", enabled=enabled,
            authorized=authorized, selected=sid in selected,
            unavailable_reason=reason,
            available=bool(enabled and authorized and reason is None), failure_reason=failure,
            login_status=status,
        ))
    origins = {field: "user_preferences" if field in saved else "application_default"
               for field in ("default_task_type", "source_ids", "keyword", "notification_email", "search_provider", "search_enabled", "analysis_provider", "analysis_model")}
    from src.analysis.providers import model_catalog
    from src.news.settings import RetentionSettings
    agent = load_agent_settings()
    return UserSettingsRead(preferences=preferences, defaults=defaults, effective=effective, origins=origins,
        sources=sources, locations=LOCATIONS, server={
            "retention": RetentionSettings().model_dump(), "platforms_enabled": merged.platforms.enabled,
            "collection": merged.model_dump(include={"enabled", "timeout", "retries", "concurrency", "interval"}),
            "search_limits": {"max_terms": filter_settings.search_max_terms,
                              "max_chars": filter_settings.search_max_chars,
                              "keyword_min_coverage": filter_settings.keyword_min_coverage,
                              "keyword_min_score": filter_settings.keyword_min_score},
            "agent_limits": agent.effective_limits(), "llm": {**model_catalog(), "default_provider": agent.ai.provider}})


async def get_user_settings(sessions, owner_id):
    preferences = await get_preferences(sessions, owner_id)
    try:
        from src.sources.feeds import directory
        personal = await directory(sessions, owner_id)
        result = await asyncio.to_thread(build_user_settings, preferences, owner_id, personal)
        from src.devices.service import authorized_jobs
        from src.sources.feeds import (
            BUILTIN_HTTP_COLLECT, usable_keys, device_source, is_opencli_search_capability,
            is_platform_capability,
        )
        if not any(BUILTIN_HTTP_COLLECT in authorized_jobs(row) for row in personal[1]):
            for source in result.sources:
                if source.channel != "opencli" and not source.unavailable_reason:
                    source.authorized = False
                    source.unavailable_reason = "local_http_required"
                    source.available = False
        result.devices = [dict(row, bridge=row["login_status"].get("_bridge"),
                               login_status={k: row["login_status"].get(k, "unknown") for k in row["capabilities"]},
                               usable=sorted(k for k in usable_keys(row)
                                             if result.server["platforms_enabled"] or not is_platform_capability(k))
                               if result.server["collection"]["enabled"] else [],
                               source_ids={k: device_source(row, k).id for k in row["capabilities"]
                                           if is_opencli_search_capability(k)})
                          for row in personal[1]]
        result.feeds = [{"id": "feed-usr-" + row["id"].hex, "url": row["url"],
                                   "verified_at": row["verified_at"]} for row in personal[0]]
        from src.accounts.credentials import list_credentials
        result.server["credentials"] = [item.model_dump(mode="json") for item in await list_credentials(sessions, owner_id)]
        return result
    except (ValueError, OSError, YAMLError):
        raise SettingsUnavailable from None


async def create_user_with_preferences(sessions, credentials, preferences=None):
    """原子创建账户及明确给出的个人设置，不再从共享文件复制偏好。"""
    owner_id = uuid4()
    from src.accounts.auth import initial_preferences
    preferences = resolve_preferences(preferences) if preferences is not None else await asyncio.to_thread(initial_preferences)
    password_hash = await asyncio.to_thread(hash_password, credentials.password.get_secret_value())
    async with sessions.begin() as session:
        row = (await session.execute(insert(users).values(id=owner_id, username=credentials.username,
            password_hash=password_hash, created_at=now()).on_conflict_do_nothing(
                index_elements=[users.c.username]).returning(users))).mappings().one_or_none()
        if row is None:
            raise UsernameTaken
        await session.execute(insert(user_preferences).values(user_id=owner_id,
            preferences=preferences.model_dump(mode="json", exclude_none=True), updated_at=now()))
    return UserRead.model_validate(row), preferences
