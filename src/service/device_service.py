"""设备只可领取本人已授权的只读采集请求。执行权由父任务控制。"""
import asyncio
import hashlib
import json
import secrets
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import delete, insert, select, update

from config.crawl_settings import CrawlSettings
from src.db.database import guard, now
from src.db.tables import device_jobs as jobs, processing_runs as runs, user_devices as devices, users
from src.service.account_service import token_digest
from src.service.personal_source_service import device_source, prune, usable_keys

_execution = ContextVar("local_collection")


@contextmanager
def local_execution(sessions, run_id, version, operation):
    token = _execution.set((sessions, run_id, version, operation))
    try:
        yield
    finally:
        _execution.reset(token)


async def bind(sessions, owner, name):
    token = secrets.token_urlsafe(36)
    uid = uuid4()
    async with sessions.begin() as session:
        await session.execute(select(users.c.id).where(users.c.id == owner).with_for_update())
        if len((await session.scalars(select(devices.c.id).where(devices.c.user_id == owner))).all()) >= 10:
            raise ValueError("最多绑定 10 台设备")
        await session.execute(insert(devices).values(id=uid, user_id=owner, name=name,
            digest=token_digest(token), capabilities=[], authorized=[]))
    return {"id": uid, "token": token}


async def set_caps(session, device, found, granted):
    granted = [key for key in dict.fromkeys(granted) if key in found]
    uid = device["id"]
    await session.execute(update(devices).where(devices.c.id == uid).values(
        capabilities=list(dict.fromkeys(found)), authorized=granted))
    await session.execute(delete(jobs).where(jobs.c.device_id == uid, jobs.c.capability.not_in(usable_keys(device).intersection(granted))))
    await prune(session, device["user_id"], f"device-{uid.hex}-",
                {device_source(device, key).id for key in granted})


async def authorize(sessions, owner, uid, keys):
    async with sessions.begin() as session:
        device = (await session.execute(select(devices).where(devices.c.user_id == owner,
            devices.c.id == uid).with_for_update())).mappings().one_or_none()
        if not device or not set(keys) <= set(device["capabilities"]):
            raise ValueError("设备或能力不可用")
        if set(keys) - set(device["authorized"]) - usable_keys(device):
            raise ValueError("平台未登录、状态不可确认或设备离线，请登录后等待同步")
        await set_caps(session, device, device["capabilities"], keys)


async def exchange(sessions, token, body):
    """设备令牌无账户读取权限。领取和回传均核对当前账户、授权、租约和领取令牌。"""
    async with sessions.begin() as session:
        device = (await session.execute(select(devices).join(users).where(
            devices.c.digest == token_digest(token), users.c.disabled_at.is_(None))
            .with_for_update(of=devices))).mappings().one_or_none()
        if not device:
            raise PermissionError
        uid = device["id"]
        if device["seen_at"] is None or device["seen_at"] < now() - timedelta(seconds=20):
            await session.execute(update(devices).where(devices.c.id == uid).values(seen_at=now()))
        if body.capabilities is not None:
            await session.execute(delete(jobs).where(jobs.c.device_id == uid,
                jobs.c.expires_at < now() - timedelta(days=1)))
            statuses = {key: body.login_status.get(key, "unknown") for key in body.capabilities}
            stamp = now()
            await session.execute(update(devices).where(devices.c.id == uid).values(
                login_status=statuses, checked_at=stamp, seen_at=stamp))
            device = dict(device, login_status=statuses, checked_at=stamp, seen_at=stamp, capabilities=body.capabilities)
            await set_caps(session, device, body.capabilities, device["authorized"])
            return {}
        valid = select(jobs).join(runs).where(jobs.c.device_id == uid,
            runs.c.owner_id == device["user_id"], runs.c.status == "running",
            jobs.c.version == runs.c.execution_version, runs.c.lease_expires_at > now(),
            jobs.c.expires_at > now(), jobs.c.result.is_(None),
            jobs.c.capability.in_(usable_keys(device).intersection(device["authorized"]))).with_for_update(skip_locked=True)
        if body.job_id:
            valid = valid.where(jobs.c.id == body.job_id, jobs.c.claim == body.claim)
        else:
            valid = valid.where(jobs.c.claim.is_(None)).order_by(jobs.c.expires_at)
        row = (await session.execute(valid.limit(1))).mappings().one_or_none()
        if not row:
            return {}
        crawl = CrawlSettings.load()
        if not crawl.enabled or not crawl.platforms.enabled:
            return {}
        if body.job_id:
            result = {"ok": body.ok, "data": [item.model_dump(mode="json") for item in body.items[:row["item_limit"]]]}
            if len(json.dumps(result, ensure_ascii=False).encode()) > crawl.max_response_bytes:
                result = {"ok": False, "data": []}
            await session.execute(update(jobs).where(jobs.c.id == row["id"]).values(result=result))
            return {"accepted": True}
        claim = uuid4()
        await session.execute(update(jobs).where(jobs.c.id == row["id"]).values(claim=claim))
        return {"job_id": row["id"], "claim": claim, "capability": row["capability"],
                "query": row["query"], "limit": row["item_limit"]}


async def request_local(settings, source):
    sessions, run_id, version, operation = _execution.get()
    uid = UUID(source.id.split("-")[1])
    capability = f"{source.site} {source.command}"
    key = hashlib.sha256(json.dumps([operation, source.id, source.query, source.limit]).encode()).hexdigest()
    async with sessions.begin() as session:
        run = await guard(session, run_id, version)
        device = (await session.execute(select(devices).where(devices.c.id == uid,
            devices.c.user_id == run["owner_id"]))).mappings().one_or_none()
        if (not device or capability not in device["authorized"] or capability not in usable_keys(device)
                or source.id != device_source(device, capability).id):
            raise ValueError("设备未授权")
        row = (await session.execute(select(jobs).where(jobs.c.run_id == run_id,
            jobs.c.key == key))).mappings().one_or_none()
        if row and row["result"] is not None and row["result"].get("ok"):
            return json.dumps(row["result"]).encode()
        if not device["seen_at"] or device["seen_at"] < now() - timedelta(minutes=2):
            raise ValueError("本地设备离线")
        if row and row["version"] == version and row["result"] is None and row["expires_at"] > now():
            job_id = row["id"]
        else:
            if row:
                await session.execute(delete(jobs).where(jobs.c.id == row["id"]))
            job_id = uuid4()
            await session.execute(insert(jobs).values(id=job_id, device_id=uid, run_id=run_id, key=key,
                version=version, capability=capability, query=source.query, item_limit=source.limit,
                expires_at=now() + timedelta(seconds=settings.platforms.timeout)))
    while True:
        await asyncio.sleep(1)
        async with sessions() as session:
            result = (await session.execute(select(jobs.c.result).where(jobs.c.id == job_id,
                jobs.c.expires_at > now()))).one_or_none()
            if result is None:
                raise ValueError("设备未及时返回或授权已撤回")
            if result.result is not None:
                return json.dumps(result.result).encode()
