"""设备只可领取本人已授权的只读采集请求。执行权由父任务控制。"""
import asyncio
import hashlib
import json
import secrets
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import timedelta
from uuid import UUID, uuid4
from urllib.parse import urlsplit

from sqlalchemy import and_, or_, delete, func, insert, select, update
from src.db.mysql import insert as pg_insert

from src.sources.settings import CrawlSettings, NewsNowSource, RAJSource
from src.db.database import ExecutionLost, guard, now
from src.db.tables import (
    device_jobs as jobs, device_pairings as pairings, processing_runs as runs,
    user_devices as devices, user_preferences, users,
)
from src.sources.errors import OpenCliAuthError, OpenCliCommandUnavailable
from src.news.identity import normalize_url
from src.accounts.auth import token_digest
from src.sources.feeds import (
    BUILTIN_FETCH_URL, BUILTIN_HTTP_COLLECT, BUILTIN_CAPABILITIES,
    device_source, is_platform_capability, prune, usable_keys,
)
from src.contracts.schemas import LocalItem
from src.contracts.errors import ErrorCode, error_info, source_failure_code
from src.db.tables import task_outbox
from src.workflow.stage import current_stage, wake_workflow
from src.telemetry.tracing import current_traceparent, span, traceparent_for
from src.devices.opencli import OpenCliConnectionUnavailable

_execution = ContextVar("local_execution")


class LocalFetchUnavailable(RuntimeError):
    """当前用户没有在线且已授权的本地 URL 读取设备。"""


class LocalFetchFailed(RuntimeError):
    """本地 URL 读取设备返回失败或超时。"""


class LocalCollectionUnavailable(ValueError):
    """没有可用于非 AI 采集的本机设备或采集能力。"""


class LocalCollectionFailed(ValueError):
    """本机设备未完成采集、超时或明确失败。"""


class PairingError(ValueError):
    """设备配对请求无效、过期或已使用。"""


class PairingPending(PairingError):
    """设备配对请求尚未通过已登录网页确认。"""


PAIRING_TTL = timedelta(minutes=10)


def authorized_jobs(device):
    """可领取的设备任务能力；旧版只授权 fetch_url 的设备也可执行本机 HTTP 采集。"""
    usable = usable_keys(device)
    allowed = usable.intersection(device["authorized"])
    if BUILTIN_FETCH_URL in allowed:
        allowed.add(BUILTIN_HTTP_COLLECT)
    if BUILTIN_HTTP_COLLECT in allowed:
        allowed.add(BUILTIN_FETCH_URL)
    return allowed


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


async def pair_start(sessions, client_id, name, *, auto_approve=False):
    """创建一次性配对请求；审批只接受已有网页会话，密钥不进入 URL 请求行。"""
    uid, secret = uuid4(), secrets.token_urlsafe(32)
    stamp = now()
    async with sessions.begin() as session:
        await session.execute(delete(pairings).where(
            pairings.c.expires_at < stamp - timedelta(days=1)))
        values = dict(
            id=uid, secret_hash=token_digest(secret), client_id=client_id, name=name,
            created_at=stamp, expires_at=stamp + PAIRING_TTL)
        if auto_approve:
            active_users = (await session.execute(select(users.c.id).where(
                users.c.disabled_at.is_(None)).order_by(users.c.created_at).limit(2))).scalars().all()
            if len(active_users) == 1:
                values.update(approved_by=active_users[0], approved_at=stamp)
        await session.execute(insert(pairings).values(**values))
    return {"request_id": str(uid), "secret": secret,
            "expires_at": (stamp + PAIRING_TTL).isoformat()}


async def pair_approve(sessions, owner, request_id, secret):
    """使用当前登录账户确认配对，同一账户重复确认保持幂等。"""
    async with sessions.begin() as session:
        row = (await session.execute(select(pairings).where(
            pairings.c.id == request_id).with_for_update())).mappings().one_or_none()
        if (not row or not secrets.compare_digest(row["secret_hash"], token_digest(secret))):
            raise PairingError("配对请求无效")
        if row["expires_at"] <= now():
            raise PairingError("配对请求已过期，请重启本机客户端")
        if row["claimed_at"] is not None:
            raise PairingError("配对请求已使用")
        if row["approved_by"] not in (None, owner):
            raise PairingError("配对请求属于其他账户")
        if row["approved_by"] is None:
            await session.execute(update(pairings).where(pairings.c.id == request_id).values(
                approved_by=owner, approved_at=now()))
    return {"ok": True}


async def _remap_preferences(session, owner, keeper_id, duplicate_ids):
    """把待删除设备的来源选择迁移到保留设备，保留其余偏好和顺序。"""
    row = (await session.execute(select(user_preferences).where(
        user_preferences.c.user_id == owner).with_for_update())).mappings().one_or_none()
    if not row:
        return
    values = dict(row["preferences"] or {})
    selected = values.get("source_ids")
    if not isinstance(selected, list):
        return
    changed = False
    remapped = []
    for sid in selected:
        if not isinstance(sid, str):
            continue
        for duplicate_id in duplicate_ids:
            prefix = f"device-{duplicate_id.hex}-"
            if sid.startswith(prefix):
                sid = f"device-{keeper_id.hex}-" + sid[len(prefix):]
                changed = True
                break
        if sid not in remapped:
            remapped.append(sid)
    if changed or remapped != selected:
        values["source_ids"] = remapped
        await session.execute(update(user_preferences).where(
            user_preferences.c.user_id == owner).values(
                preferences=values, updated_at=now()))


async def _merge_device_rows(session, owner, keeper, duplicates):
    """合并同账户重复设备记录：保留设备主键、任务、能力和有效来源选择。"""
    if not duplicates:
        return keeper
    keeper_id = keeper["id"]
    duplicate_ids = [row["id"] for row in duplicates]
    all_rows = [*duplicates, keeper]
    capabilities = list(dict.fromkeys(
        key for row in all_rows for key in (row["capabilities"] or [])))
    authorized = list(dict.fromkeys(
        key for row in all_rows for key in (row["authorized"] or [])))
    statuses = {}
    for row in all_rows:
        statuses.update(row["login_status"] or {})
    seen = [row["seen_at"] for row in all_rows if row.get("seen_at")]
    checked = [row["checked_at"] for row in all_rows if row.get("checked_at")]
    alias = jobs.alias()
    for duplicate_id in duplicate_ids:
        await session.execute(delete(jobs).where(
            jobs.c.device_id == duplicate_id,
            select(alias.c.id).where(
                alias.c.device_id == keeper_id, alias.c.run_id == jobs.c.run_id,
                alias.c.key == jobs.c.key).exists()))
        await session.execute(update(jobs).where(
            jobs.c.device_id == duplicate_id).values(device_id=keeper_id))
    from src.db.tables import device_connection_events as history
    for duplicate_id in duplicate_ids:
        for event in (await session.execute(select(history).where(history.c.device_id == duplicate_id))).mappings().all():
            values = dict(event, device_id=keeper_id)
            statement = pg_insert(history).values(**values)
            from sqlalchemy import func
            await session.execute(statement.on_conflict_do_update(
                index_elements=[history.c.device_id, history.c.event_id],
                set_={"attempts": func.greatest(history.c.attempts, statement.excluded.attempts),
                      "last_at": func.greatest(history.c.last_at, statement.excluded.last_at)}))
    await _remap_preferences(session, owner, keeper_id, duplicate_ids)
    await session.execute(delete(devices).where(devices.c.id.in_(duplicate_ids)))
    await session.execute(update(devices).where(devices.c.id == keeper_id).values(
        capabilities=capabilities, authorized=authorized, login_status=statuses,
        seen_at=max(seen) if seen else None, checked_at=max(checked) if checked else None))
    return dict(keeper, capabilities=capabilities, authorized=authorized,
                login_status=statuses, seen_at=max(seen) if seen else None,
                checked_at=max(checked) if checked else None)


async def _claim_device(session, owner, client_id, name):
    """按持久客户端身份复用设备；首次接入可安全接管同名历史手动设备。"""
    by_client = (await session.execute(select(devices).where(
        devices.c.user_id == owner, devices.c.client_id == client_id)
        .with_for_update())).mappings().all()
    keeper = dict(by_client[0]) if by_client else None
    duplicates = [dict(row) for row in by_client[1:]]
    if keeper is not None:
        legacy = (await session.execute(select(devices).where(
            devices.c.user_id == owner, devices.c.client_id.is_(None),
            devices.c.name == name, devices.c.id != keeper["id"])
            .order_by(devices.c.seen_at.desc().nullslast())
            .with_for_update())).mappings().all()
        duplicates.extend(dict(row) for row in legacy)
    else:
        legacy = (await session.execute(select(devices).where(
            devices.c.user_id == owner, devices.c.client_id.is_(None),
            devices.c.name == name)
            .order_by(devices.c.seen_at.desc().nullslast(),
                      devices.c.checked_at.desc().nullslast())
            .with_for_update())).mappings().all()
        if legacy:
            keeper = dict(legacy[0])
            duplicates.extend(dict(row) for row in legacy[1:])
    token = secrets.token_urlsafe(36)
    if keeper is None:
        uid = uuid4()
        await session.execute(insert(devices).values(
            id=uid, user_id=owner, client_id=client_id, name=name,
            digest=token_digest(token), capabilities=[], authorized=[]))
        return {"id": uid, "name": name, "token": token}
    if duplicates:
        keeper = await _merge_device_rows(session, owner, keeper, duplicates)
    await session.execute(update(devices).where(devices.c.id == keeper["id"]).values(
        client_id=client_id, name=name or keeper["name"],
        digest=token_digest(token), seen_at=now()))
    return {"id": keeper["id"], "name": name or keeper["name"], "token": token}


async def pair_claim(sessions, request_id, secret):
    """取得已审批配对的一次性设备凭证；同 client_id 重连复用同一设备主键。"""
    async with sessions.begin() as session:
        row = (await session.execute(select(pairings).where(
            pairings.c.id == request_id).with_for_update())).mappings().one_or_none()
        if (not row or not secrets.compare_digest(row["secret_hash"], token_digest(secret))):
            raise PairingError("配对请求无效")
        if row["expires_at"] <= now():
            raise PairingError("配对请求已过期，请重启本机客户端")
        if row["claimed_at"] is not None:
            raise PairingError("配对请求已使用")
        if row["approved_by"] is None:
            raise PairingPending("等待浏览器确认")
        owner = row["approved_by"]
        active = await session.scalar(select(users.c.id).where(
            users.c.id == owner, users.c.disabled_at.is_(None)).with_for_update())
        if active is None:
            raise PairingError("账户不可用")
        claimed = await _claim_device(session, owner, row["client_id"], row["name"])
        await session.execute(update(pairings).where(pairings.c.id == request_id).values(
            claimed_at=now()))
    return {"device_id": str(claimed["id"]), "token": claimed["token"],
            "name": claimed["name"]}


async def set_caps(session, device, found, granted):
    granted = [key for key in dict.fromkeys(granted) if key in found]
    uid = device["id"]
    await session.execute(update(devices).where(devices.c.id == uid).values(
        capabilities=list(dict.fromkeys(found)), authorized=granted))
    # 撤权仍清理请求；登录态变化只撤回未领取的任务，保留已领取的失败回传和完成记录。
    await session.execute(delete(jobs).where(jobs.c.device_id == uid, or_(
        jobs.c.capability.not_in(granted),
        and_(jobs.c.claim.is_(None), jobs.c.capability.not_in(usable_keys(device))))))
    await prune(session, device["user_id"], f"device-{uid.hex}-",
                {device_source(device, key).id for key in granted if is_platform_capability(key)})


async def authorize(sessions, owner, uid, keys):
    async with sessions.begin() as session:
        device = (await session.execute(select(devices).where(devices.c.user_id == owner,
            devices.c.id == uid).with_for_update())).mappings().one_or_none()
        if not device or not set(keys) <= set(device["capabilities"]):
            raise ValueError("设备或能力不可用")
        if set(keys) - set(device["authorized"]) - usable_keys(device):
            raise ValueError("平台能力暂不可使用，请检查连接或登录状态后等待同步")
        await set_caps(session, device, device["capabilities"], keys)


async def exchange(sessions, token, body):
    """设备令牌无账户读取权限。领取和回传均核对当前账户、授权、租约和领取令牌。"""
    async with sessions.begin() as session:
        device = (await session.execute(select(devices).join(users).where(
            devices.c.digest == token_digest(token), users.c.disabled_at.is_(None))
            # 只改状态，不改设备主键。允许派发事务同时取得外键检查所需的 KEY SHARE。
            .with_for_update(of=devices, key_share=True))).mappings().one_or_none()
        if not device:
            raise PermissionError
        uid = device["id"]
        from src.devices.diagnostics import save_connection_events, save_trace_batches
        from src.telemetry.transport import TraceUnavailable, TraceRejected
        rejected_events = []
        accepted_events, accepted_batches, rejected_batches = [], [], []
        try:
            accepted_events = await save_connection_events(session, device, body.connection_events)
            accepted_batches, rejected_batches = await save_trace_batches(session, device, body.trace_batches)
        except TraceRejected:
            rejected_events = [str(event.id) for event in body.connection_events]
        except TraceUnavailable:
            pass  # 留在设备本地补报；采集、领取及任务回传继续。
        def reply(value):
            return {**value,
                    **({"accepted_trace_batches": accepted_batches, "rejected_trace_batches": rejected_batches} if body.trace_batches else {}),
                    **({"accepted_connection_events": accepted_events, "rejected_connection_events": rejected_events} if body.connection_events else {})}
        if device["seen_at"] is None or device["seen_at"] < now() - timedelta(seconds=20):
            await session.execute(update(devices).where(devices.c.id == uid).values(seen_at=now()))
        if body.capabilities is not None:
            retained_run = select(runs.c.id).where(runs.c.id == jobs.c.run_id,
                runs.c.status.in_(("queued", "running", "paused"))).exists()
            await session.execute(delete(jobs).where(jobs.c.device_id == uid,
                jobs.c.expires_at < now() - timedelta(days=1), ~retained_run))
            found = list(body.capabilities)
            if body.bridge in ("missing", "error") and not any(is_platform_capability(k) for k in found):
                # 临时诊断失败不能清空已保存授权；旧平台等待重新发现。
                found.extend(k for k in device["capabilities"] if is_platform_capability(k))
            statuses = {key: body.login_status.get(key, "unknown") for key in found}
            if body.bridge:
                # 保留键不符合能力名称格式，不参与授权或任务领取。
                statuses["_bridge"] = body.bridge
            stamp = now()
            errors = {k: v for k, v in body.connection_errors.items()
                      if k in found or k in ("bridge", "auth", "catalog")}
            diagnostics = {"current": {k:v for k,v in errors.items() if v == "login_required"}}
            if errors:
                from src.devices.diagnostics import ConnectionEvent
                event = ConnectionEvent(id=uuid4(), reason="network_error", first_at=stamp, last_at=stamp,
                                        attempts=1, details={"connection_errors": errors})
                await save_connection_events(session, device, [event], strict=False)
            await session.execute(update(devices).where(devices.c.id == uid).values(
                login_status=statuses, checked_at=stamp, seen_at=stamp,
                connection_diagnostics=diagnostics))
            device = dict(device, login_status=statuses, checked_at=stamp, seen_at=stamp, capabilities=found)
            # 经网页登录配对的设备由本机登录态决定可用能力，凭据恢复后无需再次手动授权。
            granted = list(found) if device.get("client_id") else device["authorized"]
            await set_caps(session, device, found, granted)
            return reply({})
        generation = select(task_outbox.c.workflow["generation"].as_integer()).where(
            task_outbox.c.run_id == runs.c.id).correlate(runs).scalar_subquery()
        available = authorized_jobs(device)
        if body.job_id and not body.ok:
            # 已领取的请求可回报掉线/失效原因，即使刚同步成不可领取状态。
            available |= set(device["authorized"] or [])
        valid = select(jobs).join(runs).where(jobs.c.device_id == uid,
            runs.c.owner_id == device["user_id"],
            or_(and_(runs.c.status == "running", jobs.c.version == runs.c.execution_version,
                     runs.c.lease_expires_at > now(),
                     func.coalesce(runs.c.summary["progress"]["phase"].astext, "") != "pausing"),
                and_(runs.c.status.in_(("queued", "running")), jobs.c.version == generation)),
            jobs.c.expires_at > now(), jobs.c.result.is_(None),
            jobs.c.capability.in_(available)).with_for_update(skip_locked=not body.job_id)
        if body.job_id:
            # 与创建、超时恢复保持父任务先于设备请求的锁顺序。回传不能因行锁而静默丢失。
            parent = await session.scalar(select(runs.c.id).join(jobs).where(
                runs.c.owner_id == device["user_id"], jobs.c.device_id == uid,
                jobs.c.id == body.job_id, jobs.c.claim == body.claim).with_for_update(of=runs))
            if parent is None:
                return reply({})
            valid = valid.where(jobs.c.id == body.job_id, jobs.c.claim == body.claim)
        else:
            valid = valid.where(jobs.c.claim.is_(None), or_(
                runs.c.status != "running",
                func.coalesce(runs.c.summary["progress"]["phase"].astext, "") != "pausing",
            )).order_by(jobs.c.expires_at)
            # 同一设备的同站点只能有一个在途 OpenCLI 请求；跨站点继续领取。
            # 设备行锁把检查与领取放在同一事务，多个 Worker 共用 token 时也不会抢同一会话。
            active = jobs.alias("active_site_jobs")
            active_runs = runs.alias("active_site_runs")
            active_generation = select(task_outbox.c.workflow["generation"].as_integer()).where(
                task_outbox.c.run_id == active_runs.c.id).correlate(active_runs).scalar_subquery()
            busy_site = select(active.c.id).select_from(active.join(active_runs)).where(
                active.c.device_id == uid, active.c.claim.is_not(None),
                active.c.result.is_(None), active.c.expires_at > now(),
                or_(and_(active_runs.c.status == "running", active.c.version == active_runs.c.execution_version,
                         active_runs.c.lease_expires_at > now(),
                         func.coalesce(active_runs.c.summary["progress"]["phase"].astext, "") != "pausing"),
                    and_(active_runs.c.status.in_(("queued", "running")), active.c.version == active_generation)),
                func.split_part(active.c.capability, " ", 1) == func.split_part(jobs.c.capability, " ", 1),
            ).correlate(jobs).exists()
            valid = valid.where(or_(jobs.c.capability.in_(BUILTIN_CAPABILITIES), ~busy_site))
            if body.claim_scope == "builtin":
                valid = valid.where(jobs.c.capability.in_(BUILTIN_CAPABILITIES))
            elif body.claim_scope == "platform":
                valid = valid.where(jobs.c.capability.not_in(BUILTIN_CAPABILITIES))
        row = (await session.execute(valid.limit(1))).mappings().one_or_none()
        if not row:
            return reply({})
        crawl = CrawlSettings.load()
        if not crawl.enabled or (row["capability"] not in BUILTIN_CAPABILITIES and not crawl.platforms.enabled):
            return reply({})
        if body.job_id:
            if body.run_id is not None and body.run_id != row["run_id"]:
                return reply({})
            if body.execution_version is not None and body.execution_version != row["version"]:
                return reply({})
            items = body.items[:row["item_limit"]]
            if row["capability"] == BUILTIN_FETCH_URL:
                target = normalize_url(row["query"])
                if body.url is not None and normalize_url(str(body.url)) != target:
                    return reply({})
                if body.ok:
                    if len(items) != 1:
                        return reply({})
                    item = items[0]
                    if normalize_url(str(item.url)) != target:
                        return reply({})
                    if not item.title.strip() or not item.content.strip():
                        return reply({})
            result = {"ok": body.ok, "data": [item.model_dump(mode="json") for item in items]}
            if body.pagination is not None:
                result["pagination"] = body.pagination
            if body.error_type or body.error_reason:
                from src.telemetry.transport import record
                result["trace_id"] = record({"exception.type": body.error_type or "DeviceSourceFailure",
                    "exception.message": body.error_reason or ""}, run_id=row["run_id"], name="device.source",
                    event_id=row["id"], metadata={"source_id": row["capability"]})
                result["failure_code"] = {
                    "OpenCliAuthError": "login_required", "OpenCliCommandUnavailable": "source_stopped",
                    "OpenCliConnectionUnavailable": "source_stopped", "TimeoutError": "timeout",
                    "ReadTimeout": "timeout", "ConnectTimeout": "timeout"}.get(body.error_type, "failed")
            if not body.ok:
                result["error_code"] = source_failure_code(body.error_code,
                    error_type=body.error_type or "", http_status=body.http_status)
            if len(json.dumps(result, ensure_ascii=False).encode()) > crawl.max_response_bytes:
                from src.telemetry.transport import record
                tid = record({"exception.type": "ResponseTooLarge"}, run_id=row["run_id"], name="device.source")
                result = {"ok": False, "data": [], "failure_code": "failed", "trace_id": tid}
            with span("device.result", run_id=row["run_id"],
                      headers={"traceparent": body.traceparent} if body.traceparent else None):
                from src.analysis.candidate_cache import PayloadCache
                reference = await PayloadCache(row["run_id"]).save(row["id"], result)
                await session.execute(update(jobs).where(jobs.c.id == row["id"]).values(result=reference))
                await wake_workflow(session, row["run_id"])
            return reply({"accepted": True})
        with span("device.claim", run_id=row["run_id"]):
            claim = uuid4()
            await session.execute(update(jobs).where(jobs.c.id == row["id"]).values(claim=claim))
            response = {"job_id": row["id"], "claim": claim, "capability": row["capability"],
                        "query": row["query"], "limit": row["item_limit"],
                        "run_id": row["run_id"], "execution_version": row["version"],
                        "authorized": sorted(authorized_jobs(device))}
            if row.get("cursor") is not None:
                response["cursor"] = row["cursor"]
            response["traceparent"] = current_traceparent() or traceparent_for(row["run_id"])
            if row["capability"] == BUILTIN_FETCH_URL:
                response["url"] = row["query"]
            return reply(response)


def _remote_source_failure(payload, exception_class):
    payload = payload or {}
    legacy = {"login_required": ErrorCode.PLATFORM_LOGIN, "timeout": ErrorCode.TIMEOUT,
              "source_stopped": ErrorCode.COMMAND_UNAVAILABLE}
    code = source_failure_code(payload.get("error_code") or legacy.get(payload.get("failure_code")),
                               error_type=payload.get("error_type", ""), http_status=payload.get("http_status"))
    exc = exception_class(error_info(code).message)
    exc.error_code = code
    exc.stop_source = code in (ErrorCode.SOURCE_GONE, ErrorCode.SOURCE_ACCESS, ErrorCode.SOURCE_FORMAT,
                              ErrorCode.PLATFORM_LOGIN, ErrorCode.DEVICE_OFFLINE, ErrorCode.COMMAND_UNAVAILABLE)
    return exc


def _platform_result(payload):
    if payload and payload.get("ok") is True:
        return json.dumps(payload).encode()
    error = (payload or {}).get("error_type")
    code = (payload or {}).get("failure_code")
    public_code = (payload or {}).get("error_code")
    if public_code == ErrorCode.PLATFORM_LOGIN or code == "login_required" or error == "OpenCliAuthError":
        raise OpenCliAuthError("本机 OpenCLI 未登录或登录已失效")
    if public_code == ErrorCode.DEVICE_OFFLINE or error == "OpenCliConnectionUnavailable":
        raise OpenCliConnectionUnavailable("本机连接两次等待后仍未恢复，本次任务停止使用此来源")
    if code == "source_stopped" or (payload or {}).get("stop_source") or error == "OpenCliCommandUnavailable":
        raise OpenCliCommandUnavailable("本机 OpenCLI 命令不可用或未返回可解析的列表")
    if public_code == ErrorCode.TIMEOUT or code == "timeout" or error in ("TimeoutError", "ReadTimeout", "ConnectTimeout"):
        raise TimeoutError("本机 OpenCLI 命令超时")
    raise _remote_source_failure(payload, LocalCollectionFailed)


async def request_local(settings, source, *, cursor=None):
    sessions, run_id, version, operation = _execution.get()
    uid = UUID(source.id.split("-")[1])
    capability = f"{source.site} {source.command}"
    key_parts = [operation, source.id, source.query, source.limit]
    if cursor is not None:
        key_parts.append(cursor)
    key = hashlib.sha256(json.dumps(key_parts).encode()).hexdigest()
    stage = current_stage.get()
    if stage and (result := stage.result(key)) is not None:
        return _platform_result(result)
    async with sessions.begin() as session:
        run = await guard(session, run_id, version)
        if stage:
            version = stage.generation
        device = (await session.execute(select(devices).where(devices.c.id == uid,
            devices.c.user_id == run["owner_id"]))).mappings().one_or_none()
        if (not device or capability not in device["authorized"] or capability not in usable_keys(device)
                or source.id != device_source(device, capability).id):
            raise OpenCliCommandUnavailable("设备离线、未登录或平台能力未授权")
        row = (await session.execute(select(jobs).where(jobs.c.run_id == run_id,
            jobs.c.key == key))).mappings().one_or_none()
        if row and row["result"] is not None and (not stage or row["version"] == version):
            from src.analysis.candidate_cache import PayloadCache
            return _platform_result(await PayloadCache.resolve(row["result"]))
        if not device["seen_at"] or device["seen_at"] < now() - timedelta(minutes=2):
            raise LocalCollectionUnavailable("本地设备离线")
        if row and row["version"] == version and row["result"] is None and row["expires_at"] > now():
            job_id = row["id"]
        else:
            if row:
                await session.execute(delete(jobs).where(jobs.c.id == row["id"]))
            job_id = uuid4()
            await session.execute(insert(jobs).values(id=job_id, device_id=uid, run_id=run_id, key=key,
                version=version, capability=capability, query=source.query, item_limit=source.limit,
                # 为命令重试、两次 10 秒等待和诊断留出总预算。
                cursor=cursor, expires_at=now() + timedelta(seconds=settings.platforms.timeout * 4 + 40)))
    if stage:
        stage.defer(key, job_id)
    while True:
        await asyncio.sleep(1)
        async with sessions() as session:
            run = (await session.execute(select(runs.c.status, runs.c.execution_version,
                runs.c.lease_expires_at).where(runs.c.id == run_id))).mappings().one_or_none()
            if (not run or run["status"] != "running" or run["execution_version"] != version
                    or run["lease_expires_at"] <= now()):
                raise ExecutionLost("任务已取消或执行权已失效")
            result = (await session.execute(select(jobs.c.result).where(
                jobs.c.id == job_id, jobs.c.expires_at > now()))).one_or_none()
            if result is None:
                raise ValueError("设备未及时返回或授权已撤回")
            if result.result is not None:
                from src.analysis.candidate_cache import PayloadCache
                return _platform_result(await PayloadCache.resolve(result.result))


def _validate_fetched_page(result, target):
    from src.contracts.schemas import LocalItem
    if not result or result.get("ok") is not True:
        raise _remote_source_failure(result, LocalFetchFailed)
    data = result.get("data") or []
    if len(data) != 1:
        raise LocalFetchFailed("本地设备返回的正文格式无效")
    try:
        item = LocalItem.model_validate(data[0])
    except ValueError:
        raise LocalFetchFailed("本地设备返回的正文格式无效") from None
    if normalize_url(str(item.url)) != normalize_url(target):
        raise LocalFetchFailed("本地设备返回了不同 URL 的内容")
    if not item.content.strip() or not item.title.strip():
        raise LocalFetchFailed("本地设备未返回可用正文")
    return item.model_dump(mode="json")


async def request_local_url(settings, url, *, timeout=None):
    """为当前用户创建/复用本机 URL 读取任务并等待结果；不跨用户、不设分布式锁。"""
    context = _execution.get(None)
    if context is None:
        raise LocalFetchUnavailable("缺少本地执行上下文")
    sessions, run_id, version, _operation = context
    normalized = normalize_url(str(url))
    key = hashlib.sha256(json.dumps(["fetch_url", normalized]).encode()).hexdigest()
    wait_seconds = float(timeout if timeout is not None else getattr(settings, "local_fetch_timeout", 15.0))
    wait_seconds = max(1.0, min(wait_seconds, 120.0))
    stage = current_stage.get()
    if stage and (result := stage.result(key, body=True)) is not None:
        return _validate_fetched_page(result, normalized)
    async with sessions.begin() as session:
        run = await guard(session, run_id, version)
        if stage:
            version = stage.generation
        owner = run["owner_id"]
        if owner is None:
            raise LocalFetchUnavailable("系统任务没有可用的个人本机设备")
        rows = (await session.execute(select(devices).where(devices.c.user_id == owner)
            .order_by(devices.c.seen_at.desc().nullslast()))).mappings().all()
        candidates = [device for device in rows
                      if BUILTIN_FETCH_URL in usable_keys(device)
                      and BUILTIN_FETCH_URL in authorized_jobs(device)]
        if not candidates:
            raise LocalFetchUnavailable("当前用户没有在线且已授权的本机 URL 读取设备")
        device = candidates[0]
        host_labels = set((urlsplit(normalized).hostname or "").split("."))
        if any(key.split()[0] in host_labels for key in authorized_jobs(device) if " " in key):
            # URL 读取可能复用已授权的 OpenCLI 登录态，留出同样的恢复预算。
            wait_seconds = max(wait_seconds, settings.platforms.timeout * 4 + 40)
        row = (await session.execute(select(jobs).where(jobs.c.run_id == run_id, jobs.c.key == key)
            .with_for_update())).mappings().one_or_none()
        if row and row["result"] is not None and row["version"] == version:
            from src.analysis.candidate_cache import PayloadCache
            return _validate_fetched_page(await PayloadCache.resolve(row["result"]), normalized)
        if (row and row["version"] == version and row["result"] is None
                and row["expires_at"] > now() and row["device_id"] == device["id"]):
            job_id = row["id"]
        else:
            if row:
                await session.execute(delete(jobs).where(jobs.c.id == row["id"]))
            job_id = uuid4()
            inserted = await session.scalar(pg_insert(jobs).values(
                id=job_id, device_id=device["id"], run_id=run_id, key=key, version=version,
                capability=BUILTIN_FETCH_URL, query=normalized, item_limit=1,
                expires_at=now() + timedelta(seconds=wait_seconds)
            ).on_conflict_do_nothing(index_elements=[jobs.c.run_id, jobs.c.key]).returning(jobs.c.id))
            if inserted is None:
                existing = (await session.execute(select(jobs.c.id, jobs.c.device_id).where(
                    jobs.c.run_id == run_id, jobs.c.key == key))).mappings().one()
                job_id = existing["id"]
                device = {"id": existing["device_id"]}
    if stage:
        stage.defer(key, job_id)
    while True:
        await asyncio.sleep(0.25)
        async with sessions() as session:
            run = (await session.execute(select(runs.c.status, runs.c.execution_version,
                runs.c.lease_expires_at).where(runs.c.id == run_id))).mappings().one_or_none()
            if (not run or run["status"] != "running" or run["execution_version"] != version
                    or run["lease_expires_at"] <= now()):
                raise ExecutionLost("任务已取消或执行权已失效")
            result = (await session.execute(select(jobs.c.result, jobs.c.expires_at).where(
                jobs.c.id == job_id, jobs.c.device_id == device["id"]))).mappings().one_or_none()
            if result is None:
                raise LocalFetchFailed("设备授权已撤回或任务已被移除")
            if result["result"] is not None:
                from src.analysis.candidate_cache import PayloadCache
                return _validate_fetched_page(await PayloadCache.resolve(result["result"]), normalized)
            if result["expires_at"] <= now():
                raise LocalFetchFailed("本地设备未及时返回")


def _http_collect_descriptor(settings, source):
    if isinstance(source, NewsNowSource):
        return {
            "kind": "newsnow", "source": source.model_dump(mode="json"),
            "url": str(settings.newsnow.api_url), "params": {"id": source.id},
            "headers": dict(settings.newsnow.headers), "limit": source.limit,
        }
    if isinstance(source, RAJSource):
        return {"kind": "feed", "source": source.model_dump(mode="json"),
                "url": str(source.url), "limit": source.limit}
    raise ValueError("来源不是普通 HTTP 采集来源")


def _validate_http_collect_result(result):
    if not result or result.get("ok") is not True:
        raise _remote_source_failure(result, LocalCollectionFailed)
    data = result.get("data") or []
    if not isinstance(data, list) or len(data) > 100:
        raise LocalCollectionFailed("本机设备返回的来源数据格式无效")
    try:
        return [LocalItem.model_validate(item) for item in data]
    except ValueError:
        raise LocalCollectionFailed("本机设备返回的来源数据格式无效") from None


async def request_local_http_collect(settings, source, *, timeout=None):
    """把 NewsNow/RSS/Atom 来源下发到当前用户设备；离线或未授权明确失败，不回退服务器。"""
    context = _execution.get(None)
    if context is None:
        raise LocalCollectionUnavailable("缺少本地执行上下文")
    sessions, run_id, version, _operation = context
    descriptor = _http_collect_descriptor(settings, source)
    descriptor_text = json.dumps(descriptor, ensure_ascii=False, sort_keys=True)
    key = hashlib.sha256(json.dumps(["http_collect", descriptor_text],
                                    ensure_ascii=False).encode()).hexdigest()
    wait_seconds = float(timeout if timeout is not None else getattr(settings, "local_collect_timeout", 30.0))
    wait_seconds = max(1.0, min(wait_seconds, 300.0))
    stage = current_stage.get()
    if stage and (result := stage.result(key)) is not None:
        return _validate_http_collect_result(result)
    async with sessions.begin() as session:
        run = await guard(session, run_id, version)
        if stage:
            version = stage.generation
        owner = run["owner_id"]
        if owner is None:
            raise LocalCollectionUnavailable("系统任务没有可用的个人本机设备")
        rows = (await session.execute(select(devices).where(devices.c.user_id == owner)
            .order_by(devices.c.seen_at.desc().nullslast()))).mappings().all()
        if not rows:
            raise LocalCollectionUnavailable("当前用户没有已绑定的本机设备，请启动并同步 Local Worker 后重试")
        usable_devices = [device for device in rows if BUILTIN_HTTP_COLLECT in authorized_jobs(device)]
        if not usable_devices:
            if any(usable_keys(device) for device in rows):
                raise LocalCollectionUnavailable("本机设备未授权非 AI 采集能力，请先在信息源页授权 fetch_url 或 http_collect")
            if any(set(device["capabilities"] or []).intersection(BUILTIN_CAPABILITIES) for device in rows):
                raise LocalCollectionUnavailable("用户设备离线，无法执行本机非 AI 采集，请启动 Local Worker 后重试")
            if not any(usable_keys(device) for device in rows):
                raise LocalCollectionUnavailable("当前本机设备未同步 HTTP 采集能力，请更新并重启 Local Worker")
            raise LocalCollectionUnavailable("当前本机设备不支持非 AI 采集，请更新 Local Worker")
        device = usable_devices[0]
        row = (await session.execute(select(jobs).where(jobs.c.run_id == run_id, jobs.c.key == key)
            .with_for_update())).mappings().one_or_none()
        if row and row["result"] is not None and row["version"] == version:
            from src.analysis.candidate_cache import PayloadCache
            return _validate_http_collect_result(await PayloadCache.resolve(row["result"]))
        if (row and row["version"] == version and row["result"] is None
                and row["expires_at"] > now() and row["device_id"] == device["id"]):
            job_id = row["id"]
        else:
            if row:
                await session.execute(delete(jobs).where(jobs.c.id == row["id"]))
            job_id = uuid4()
            inserted = await session.scalar(pg_insert(jobs).values(
                id=job_id, device_id=device["id"], run_id=run_id, key=key, version=version,
                capability=BUILTIN_HTTP_COLLECT, query=descriptor_text,
                item_limit=min(int(source.limit), 100),
                expires_at=now() + timedelta(seconds=wait_seconds),
            ).on_conflict_do_nothing(index_elements=[jobs.c.run_id, jobs.c.key]).returning(jobs.c.id))
            if inserted is None:
                existing = (await session.execute(select(jobs.c.id, jobs.c.device_id).where(
                    jobs.c.run_id == run_id, jobs.c.key == key))).mappings().one()
                job_id = existing["id"]
                device = {"id": existing["device_id"]}
    if stage:
        stage.defer(key, job_id)
    while True:
        await asyncio.sleep(0.25)
        async with sessions() as session:
            run = (await session.execute(select(runs.c.status, runs.c.execution_version,
                runs.c.lease_expires_at).where(runs.c.id == run_id))).mappings().one_or_none()
            if (not run or run["status"] != "running" or run["execution_version"] != version
                    or run["lease_expires_at"] <= now()):
                raise ExecutionLost("任务已取消或执行权已失效")
            result = (await session.execute(select(jobs.c.result, jobs.c.expires_at).where(
                jobs.c.id == job_id, jobs.c.device_id == device["id"]))).mappings().one_or_none()
            if result is None:
                raise LocalCollectionFailed("设备授权已撤回或任务已被移除")
            if result["result"] is not None:
                from src.analysis.candidate_cache import PayloadCache
                return _validate_http_collect_result(await PayloadCache.resolve(result["result"]))
            if result["expires_at"] <= now():
                raise LocalCollectionFailed("等待用户设备离线或采集超时，未回退服务器抓取")
