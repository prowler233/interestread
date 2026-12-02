"""设置归属、实际生效值及开发期从当前配置初始化账户。"""
import asyncio
from uuid import uuid4

from sqlalchemy.dialects.postgresql import insert
from yaml import YAMLError

from config.agent_settings import load_agent_settings
from config.crawl_settings import CrawlSettings
from config.filter_settings import FilterSystemSettings
from src.db.database import now
from src.db.tables import user_preferences, users
from src.schemas import SettingsSource, UserPreferencesBody, UserRead, UserSettingsRead
from src.service.account_service import UsernameTaken, get_preferences, hash_password, neutral_preferences, resolve_preferences
from src.service.source_service import authorized_crawl


class SettingsUnavailable(ValueError):
    """系统设置当前不可读取或未通过校验。"""


LOCATIONS = [
    {"key": "default_task_type, source_ids, keyword, notification_email", "scope": "user", "storage": "PostgreSQL user_preferences",
     "edit_via": "PUT /api/me/preferences；整体替换，null 重置为应用中性初值，不读取全局个人偏好"},
    {"key": "source_catalog, source_enabled, collection_limits", "scope": "server", "storage": "config/crawl.yaml",
     "edit_via": "部署者修改服务端文件或 CRAWL_* 环境变量；用户选择来源不改变目录和授权"},
    {"key": "search_limits", "scope": "server", "storage": "config/filter.yaml",
     "edit_via": "部署者仅设置查询拆分限制；此文件不再接受关键词"},
    {"key": "model, agent_limits, prompts", "scope": "server", "storage": "config/agent.yaml, config/prompts/",
     "edit_via": "部署者修改服务端策略；不接受个人设置覆盖预算上限和提示词"},
    {"key": "credentials, database, redis, registration, dispatch", "scope": "server", "storage": ".env / 环境变量",
     "edit_via": "部署者修改并按部署方式重启相应进程；密钥不进入个人偏好或任务快照"},
    {"key": "platform_login, worker_identity", "scope": "device", "storage": "所属设备的本地安全存储",
     "edit_via": "设备绑定和 Local Worker 尚未实现；用户账户不能使用服务器 OpenCLI 登录态"},
]


def build_user_settings(preferences, owner_id):
    crawl, filter_settings = CrawlSettings.load(), FilterSystemSettings.load()
    defaults = neutral_preferences()
    personal = preferences.model_dump(mode="json", exclude_none=True)
    effective = resolve_preferences(preferences)
    allowed_ids = {source.id for source in authorized_crawl(crawl, owner_id).iter_sources() if source.enabled}
    selected = set(effective.source_ids or [])
    channels = {"newsnow": "newsnow", "RAJ": "feed", "platforms": "opencli"}
    sources = [SettingsSource(id=source.id, name=source.name, channel=channels[source.adapter], enabled=source.enabled,
        authorized=source.adapter != "platforms", selected=source.id in selected,
        unavailable_reason=("device_authorization_required" if source.adapter == "platforms" else
                            "disabled_by_server" if source.id not in allowed_ids else None))
        for source in crawl.iter_sources()]
    origins = {field: "user_preferences" if field in personal else "application_default"
               for field in ("default_task_type", "source_ids", "keyword", "notification_email")}
    return UserSettingsRead(preferences=preferences, defaults=defaults, effective=effective, origins=origins,
        sources=sources, locations=LOCATIONS, server={
            "collection": crawl.model_dump(include={"enabled", "timeout", "retries", "concurrency", "interval"}),
            "search_limits": {"max_terms": filter_settings.search_max_terms, "max_chars": filter_settings.search_max_chars},
            "agent_limits": load_agent_settings().effective_limits()})


async def get_user_settings(sessions, owner_id):
    preferences = await get_preferences(sessions, owner_id)
    try:
        return await asyncio.to_thread(build_user_settings, preferences, owner_id)
    except (ValueError, OSError, YAMLError):
        raise SettingsUnavailable from None


async def create_user_with_preferences(sessions, credentials, preferences=None):
    """原子创建账户及明确给出的个人设置，不再从共享文件复制偏好。"""
    owner_id = uuid4()
    preferences = resolve_preferences(preferences)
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
