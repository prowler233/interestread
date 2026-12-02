"""将旧文件中的个人设置迁入指定账户，确认入库后移除原文件字段。"""
import asyncio
import json
import os
import stat
import tempfile
from io import StringIO
from pathlib import Path

from dotenv import dotenv_values
from dotenv.parser import parse_stream
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
import yaml

from config.crawl_settings import CrawlSettings
from config.filter_settings import FilterSystemSettings
from src.db.database import now
from src.db.tables import users, user_preferences
from src.schemas import UserPreferencesBody
from src.service.account_service import resolve_preferences
from src.service.source_service import authorized_crawl


def personal_env_key(key):
    key = (key or "").upper()
    return key in ("TASK_DEFAULT_TASK_TYPE", "SMTP_TO_EMAIL", "FILTER_KEYWORD") or key.startswith("FILTER_KEYWORD__")


def read_legacy_settings(root):
    """只按固定项目文件定位旧字段；不输出或另存含密钥的原文件。"""
    root = Path(root).resolve()
    paths = [root / "config/filter.yaml", root / "config/task.yaml", root / ".env"]
    if any(path.is_symlink() for path in paths):
        raise ValueError("迁移文件不能是符号链接")
    originals = {path: path.read_bytes() for path in paths if path.exists()}
    filters = yaml.safe_load(originals.get(paths[0], b"{}")) or {}
    task = yaml.safe_load(originals.get(paths[1], b"{}")) or {}
    if not isinstance(filters, dict) or filters.keys() - {"keyword", "search_max_terms", "search_max_chars"}:
        raise ValueError("旧 filter.yaml 包含未知字段，未清理文件")
    if not isinstance(task, dict) or task.keys() - {"default_task_type"}:
        raise ValueError("旧 task.yaml 包含未知字段，未清理文件")
    env_text = originals.get(paths[2], b"").decode("utf-8-sig")
    bindings = list(parse_stream(StringIO(env_text)))
    if any(binding.error for binding in bindings):
        raise ValueError("环境文件解析失败，未清理文件")
    env = {key.upper(): value for key, value in dotenv_values(stream=StringIO(env_text)).items()}
    env.update({key.upper(): value for key, value in os.environ.items() if personal_env_key(key)})
    values = {}
    mode = env.get("TASK_DEFAULT_TASK_TYPE") or task.get("default_task_type")
    if mode is not None:
        values["default_task_type"] = mode
    keyword = filters.get("keyword")
    if env.get("FILTER_KEYWORD"):
        keyword = json.loads(env["FILTER_KEYWORD"])
    if keyword is not None or any(key.startswith("FILTER_KEYWORD__") for key in env):
        keyword = dict(keyword or {})
        for field in ("include", "exclude"):
            key = "FILTER_KEYWORD__" + field.upper()
            if env.get(key) is not None:
                keyword[field] = json.loads(env[key])
        values["keyword"] = keyword
    if env.get("SMTP_TO_EMAIL"):
        values["notification_email"] = env["SMTP_TO_EMAIL"]
    try:
        values = UserPreferencesBody.model_validate(values).model_dump(mode="json", exclude_none=True)
    except ValueError:
        raise ValueError("旧个人设置未通过校验，未写入数据库或清理文件") from None
    system_filter = {key: value for key, value in filters.items() if key != "keyword"}
    FilterSystemSettings(_env_file=None, **system_filter)
    cleaned = {paths[0]: ("# 仅保存服务端查询拆分限制；个人关键词在 user_preferences。\n" +
                          yaml.safe_dump(system_filter, allow_unicode=True, sort_keys=False)).encode("utf-8")}
    if paths[2] in originals:
        cleaned[paths[2]] = "".join(binding.original.string for binding in bindings if not personal_env_key(binding.key)).encode("utf-8")
    return originals, cleaned, paths[1], values


async def migrate_personal_settings(sessions, username, root):
    """先事务核对并保存，再清理文件；重跑不覆盖已保存的个人设置。"""
    originals, cleaned, task_path, legacy = await asyncio.to_thread(read_legacy_settings, root)
    async with sessions.begin() as session:
        user = (await session.execute(select(users).where(users.c.username == username).with_for_update())).mappings().one_or_none()
        if user is None or user["disabled_at"] is not None:
            raise ValueError("目标用户不存在或不可用，未清理文件")
        existing = (await session.execute(select(user_preferences.c.preferences).where(
            user_preferences.c.user_id == user["id"]).with_for_update())).scalar_one_or_none() or {}
        for key, value in legacy.items():
            if existing.get(key) is not None and existing[key] != value:
                raise ValueError(f"个人设置 {key} 与旧文件不同，未覆盖数据库或清理文件")
        merged = {**existing, **legacy}
        if merged.get("source_ids") is None:
            crawl = await asyncio.to_thread(CrawlSettings.load, Path(root) / "config/crawl.yaml")
            merged["source_ids"] = [source.id for source in authorized_crawl(crawl, user["id"]).iter_sources() if source.enabled]
        preferences = resolve_preferences(merged)
        values = preferences.model_dump(mode="json", exclude_none=True)
        await session.execute(insert(user_preferences).values(user_id=user["id"], preferences=values,
            updated_at=now()).on_conflict_do_update(index_elements=[user_preferences.c.user_id],
                set_={"preferences": values, "updated_at": now()}))

    def clean():
        if any(not path.exists() or path.read_bytes() != content for path, content in originals.items()):
            raise ValueError("迁移期间文件发生变化；数据库已保存，未清理文件，请重试")
        for path, content in cleaned.items():
            # 同目录原子替换，避免清理过程中写失败损坏仍需保留的系统凭据。
            staged = None
            try:
                with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".personal-settings-", delete=False) as stream:
                    staged = Path(stream.name)
                    stream.write(content)
                    stream.flush()
                    os.fsync(stream.fileno())
                if path.exists():
                    staged.chmod(stat.S_IMODE(path.stat().st_mode))
                os.replace(staged, path)
            finally:
                if staged is not None:
                    staged.unlink(missing_ok=True)
        if task_path in originals:
            task_path.unlink()
    await asyncio.to_thread(clean)
    return {"username": username, "migrated_fields": sorted(legacy), "source_count": len(preferences.source_ids or []),
            "notification_email_saved": bool(preferences.notification_email), "files_cleaned": True}
