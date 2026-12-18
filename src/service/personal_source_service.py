"""合并个人已验证的 Feed 和设备授权，不从订阅选择推断执行权限。"""
import asyncio
from uuid import UUID, uuid4
from datetime import timedelta

import httpx
from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert

from config.crawl_settings import CrawlSettings, PlatformSource, RAJSource
from src.db.database import now
from src.db.tables import user_devices, user_feeds, user_preferences, users
from src.news.parse import ParseStats, parse_source
from src.news.public_feed import download_feed

BUILTIN_FETCH_URL = "fetch_url"
BUILTIN_HTTP_COLLECT = "http_collect"
BUILTIN_CAPABILITIES = (BUILTIN_FETCH_URL, BUILTIN_HTTP_COLLECT)


def is_platform_capability(capability):
    return capability not in BUILTIN_CAPABILITIES and " " in capability


def usable_keys(device):
    """允许当前可用的登录或访客命令；明确要求登录的命令等下次检查。"""
    if (not device["seen_at"] or device["seen_at"] < now() - timedelta(minutes=2)
            or not device["checked_at"] or device["checked_at"] < now() - timedelta(minutes=15)):
        return set()
    statuses = device["login_status"]
    browser_ready = statuses.get("_bridge") not in ("disconnected", "missing", "error")
    diagnostics = (device.get("connection_diagnostics") or {}).get("current", {})
    return {
        key for key in device["capabilities"]
        if diagnostics.get(key) != "login_required"
        and (statuses.get(key) == "public" or (
            browser_ready and statuses.get(key) in ("logged_in", "not_logged_in")))
    }


def device_source(device, capability):
    site, command = capability.split()
    return PlatformSource(id=f"device-{device['id'].hex}-{site}.{command}",
        name=f"{device['name']} · {capability}", site=site, command=command,
        args=["{query}"] if command == "search" else [], limit_flag=None,
        fields={key: key for key in ("title", "url", "author", "source_excerpt", "content", "published_at")})


async def directory(sessions, owner):
    async with sessions() as session:
        feeds = (await session.execute(select(user_feeds).where(user_feeds.c.user_id == owner)
            .order_by(user_feeds.c.verified_at))).mappings().all()
        devices = (await session.execute(select(user_devices.c.id, user_devices.c.name, user_devices.c.seen_at,
            user_devices.c.login_status, user_devices.c.checked_at, user_devices.c.connection_diagnostics,
            user_devices.c.capabilities, user_devices.c.authorized).where(user_devices.c.user_id == owner)
            .order_by(user_devices.c.id))).mappings().all()
    return feeds, devices


def merge_directory(crawl, personal, *, include_unavailable_devices=False):
    if personal is None:
        return crawl
    feeds, devices = personal
    added = [RAJSource(id="feed-usr-" + row["id"].hex, name=row["name"], url=row["url"]) for row in feeds]
    platforms = []
    for device in devices:
        allowed = set(device["capabilities"]) if include_unavailable_devices else usable_keys(device)
        platforms.extend(device_source(device, key) for key in device["authorized"]
                         if key in allowed and is_platform_capability(key))
    merged = crawl.model_copy(update={
        "RAJ": crawl.RAJ.model_copy(update={"feeds": [*crawl.RAJ.feeds, *added]}),
        "platforms": crawl.platforms.model_copy(update={"sources": platforms, "web_read_hosts": []})})
    merged.unique_ids()
    return merged


async def add_feed(sessions, owner, body):
    crawl = CrawlSettings.load()
    if not crawl.enabled or not crawl.RAJ.enabled:
        raise ValueError("服务器已停用 Feed")
    uid = uuid4()
    source = RAJSource(id="feed-usr-" + uid.hex, name=body.name, url=body.url)
    if any(feed.url == source.url for feed in crawl.RAJ.feeds):
        raise ValueError("公共目录已有该 Feed")
    try:
        payload, base, _ = await download_feed(source.url, crawl)
        await asyncio.to_thread(parse_source, source, payload, base, stats=ParseStats())
    except (httpx.HTTPError, OSError, ValueError, httpx.InvalidURL, RecursionError):
        raise ValueError("无法拉取或解析公开 Feed，请检查地址及格式") from None
    async with sessions.begin() as session:
        await session.execute(select(users.c.id).where(users.c.id == owner).with_for_update())
        if len((await session.scalars(select(user_feeds.c.id).where(user_feeds.c.user_id == owner))).all()) >= 100:
            raise ValueError("个人 Feed 已达 100 个")
        saved = await session.scalar(insert(user_feeds).values(id=uid, user_id=owner, url=str(source.url),
            name=source.name, verified_at=now()).on_conflict_do_nothing().returning(user_feeds.c.id))
        if not saved:
            raise ValueError("已添加该 Feed")
    return {"id": source.id}


async def prune(session, owner, prefix, keep=()):
    prefs = await session.scalar(select(user_preferences.c.preferences).where(
        user_preferences.c.user_id == owner).with_for_update())
    if prefs and prefs.get("source_ids"):
        prefs["source_ids"] = [key for key in prefs["source_ids"] if not key.startswith(prefix) or key in keep]
        await session.execute(update(user_preferences).where(user_preferences.c.user_id == owner)
            .values(preferences=prefs, updated_at=now()))


async def remove(sessions, owner, uid: UUID, *, device=False):
    table = user_devices if device else user_feeds
    async with sessions.begin() as session:
        deleted = await session.scalar(delete(table).where(table.c.user_id == owner, table.c.id == uid)
                                       .returning(table.c.id))
        if deleted:
            await prune(session, owner, f"device-{uid.hex}-" if device else "feed-usr-" + uid.hex)
    return bool(deleted)
