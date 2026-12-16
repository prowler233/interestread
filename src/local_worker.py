"""个人设备运行 python -m src.local_worker 服务地址。凭证由终端输入，登录态留在本机。"""
import argparse
import asyncio
import json
import logging
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, UTC
from uuid import uuid4

import httpx

from config.crawl_settings import CrawlSettings, NewsNowSource, RAJSource
from src.news.page_fetch import fetch_http_resource, fetch_url_page, validate_public_url
from src.news.collect import _run_opencli
from src.news.parse import ParseStats, normalize_url, parse_source
from src.schemas import DeviceExchange, LocalItem
from src.tracing import (
    current_traceparent, log_event, log_exception_once, redact, span,
)
from src.logging_setup import configure_logging

FETCH_URL_CAPABILITY = "fetch_url"
HTTP_COLLECT_CAPABILITY = "http_collect"
BUILTIN_CAPABILITIES = (FETCH_URL_CAPABILITY, HTTP_COLLECT_CAPABILITY)
HTTP_SLOT_CONCURRENCY = 4


logger = logging.getLogger(__name__)


def default_device_name():
    name = (socket.gethostname() or "本机").strip()
    return (name or "本机")[:64]


def credential_path():
    override = os.environ.get("INTERESTREAD_DEVICE_FILE")
    if override:
        return Path(override).expanduser()
    base = os.environ.get("XDG_CONFIG_HOME")
    root = Path(base).expanduser() if base else Path.home() / ".config"
    return root / "interestread" / "device.json"


def load_device_identity(path=None):
    """读取持久客户端身份；首次生成稳定 client_id，不生成或打印明文令牌日志。"""
    path = Path(path or credential_path())
    data = {}
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            data = loaded
    except (OSError, ValueError):
        data = {}
    client_id = data.get("client_id") if isinstance(data.get("client_id"), str) else ""
    if not re.fullmatch(r"[A-Za-z0-9._:-]{8,128}", client_id):
        client_id = "ir-" + uuid4().hex
    name = data.get("name") if isinstance(data.get("name"), str) else ""
    name = (name.strip() or default_device_name())[:64] or default_device_name()
    return {
        "path": str(path), "client_id": client_id, "name": name,
        "token": data.get("token") if isinstance(data.get("token"), str) else None,
        "device_id": data.get("device_id") if isinstance(data.get("device_id"), str) else None,
        "server": data.get("server") if isinstance(data.get("server"), str) else None,
    }


def save_device_identity(identity):
    """原子写入权限为 0600 的本地凭证文件，目录权限 0700。"""
    path = Path(identity["path"])
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    payload = {key: identity.get(key) for key in
               ("client_id", "name", "token", "device_id", "server") if identity.get(key)}
    fd, temporary = tempfile.mkstemp(prefix=".device-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            try:
                os.fchmod(handle.fileno(), 0o600)
            except OSError:
                pass
            json.dump(payload, handle, ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    except BaseException:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise
    return path


class DeviceTokenInvalid(PermissionError):
    """本地保存的设备凭证已被撤销或失效，需要重新配对。"""


class PairingUnavailable(RuntimeError):
    """网页登录配对未完成或到期。"""


def open_pairing_page(url):
    try:
        import webbrowser
        if webbrowser.open(url, new=2):
            return True
    except Exception:
        pass
    # WSL 中默认浏览器可能只存在于 Windows 侧；自动打开配对页，失败时由终端打印地址。
    for command in (["wslview", url], ["cmd.exe", "/c", "start", "", url], ["xdg-open", url]):
        if shutil.which(command[0]):
            try:
                subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                return True
            except OSError:
                continue
    return False


async def pair_device(server, identity, *, open_browser=True, timeout=600, poll_interval=1.0):
    """通过已登录的 InterestRead 网页一次性确认，自动取得设备凭证。"""
    async with httpx.AsyncClient(base_url=server, trust_env=False, timeout=20) as client:
        started = await client.post("/api/device/pair/start", json={
            "client_id": identity["client_id"], "name": identity["name"]})
        started.raise_for_status()
        data = started.json()
        request_id, secret = data["request_id"], data["secret"]
        approval_url = server.rstrip("/") + f"/#device-pair/{request_id}/{secret}"
        if open_browser:
            open_pairing_page(approval_url)
        print("请在已登录 InterestRead 的浏览器中确认本机连接；"
              f"如未自动打开，请访问：{approval_url}", flush=True)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                claimed = await client.post("/api/device/pair/claim", json={
                    "request_id": request_id, "secret": secret})
            except httpx.TransportError:
                await asyncio.sleep(poll_interval)
                continue
            if claimed.status_code == 200:
                return claimed.json()
            if claimed.status_code == 425:
                await asyncio.sleep(poll_interval)
                continue
            raise PairingUnavailable(claimed.json().get("detail", "设备配对失败"))
    raise PairingUnavailable("设备配对等待超时，请确认网页已登录后重新启动本机客户端")


async def bridge_status(settings):
    """读取 OpenCLI 诊断结果，忽略浏览器配置、身份等其他字段。"""
    try:
        result = json.loads(await _run_opencli(settings, "doctor"))
        data = result["data"]
        if result.get("ok") is not True or data.get("daemonRunning") is not True:
            return "error"
        return "connected" if data.get("extensionConnected") is True else "disconnected"
    except (OSError, TimeoutError, ValueError, KeyError, TypeError, AttributeError):
        return "error"


def find_cli():
    """在当前执行环境查找 OpenCLI，未安装时允许启动器继续提供其他渠道。"""
    if not shutil.which("opencli"):
        for folder in sorted((Path.home() / ".nvm/versions/node").glob("*/bin"), reverse=True):
            if shutil.which("opencli", path=str(folder)):
                os.environ["PATH"] = str(folder) + os.pathsep + os.environ.get("PATH", "")
                break
    return shutil.which("opencli")


async def discover(settings):
    """逐页读取本机目录，只同步支持的只读搜索和榜单命令。"""
    found = set()
    offset = 0
    for _ in range(100):
        response = json.loads(await _run_opencli(settings, "list", "--offset", str(offset), "--limit", "100", "-f", "json"))
        data = response["data"]
        for entry in data["commands"]:
            key = entry["command"]
            if entry.get("access") == "read" and re.fullmatch(
                    r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,62} (search|hot|trending|latest|top|hot-search|ranking)", key):
                found.add(key)
        next_offset = data.get("nextOffset")
        if next_offset is None:
            return sorted(found)
        if next_offset <= offset:
            break
        offset = next_offset
    raise ValueError("OpenCLI 目录分页异常")


async def login_states(settings, capabilities, public_cache=None):
    """只传递状态枚举，绝不上传 OpenCLI 返回的身份、错误详情或登录材料。"""
    states = {key: ("public" if key in BUILTIN_CAPABILITIES else "unknown") for key in capabilities}
    platform_capabilities = [key for key in capabilities if key not in BUILTIN_CAPABILITIES]
    if not platform_capabilities:
        return states
    sites = sorted({key.split()[0] for key in platform_capabilities})
    try:
        result = json.loads(await _run_opencli(settings, "auth", "status", "--site", ",".join(sites),
            "--timeout", "4", "--concurrency", "5", "-f", "json"))
        if result.get("ok") is not True or not isinstance(result.get("data"), list):
            return states
        statuses = {row["site"]: row["status"].replace("-", "_") for row in result["data"]}
    except (OSError, ValueError, TimeoutError, AttributeError, KeyError, TypeError):
        return {**states, **{key: "error" for key in platform_capabilities}}
    # 没有登录适配器时，只开放命令元数据明确标为不依赖浏览器的只读能力。
    cache = public_cache if public_cache is not None else {}
    gate = asyncio.Semaphore(4)

    async def inspect_site(site):
        if site in statuses or site in cache:
            return
        try:
            async with gate:
                spec = json.loads(await _run_opencli(settings, site, "--help", "-f", "json"))
            if spec.get("site") == site:
                cache[site] = {site + " " + row["name"] for row in spec["commands"]
                               if row.get("browser") is False and row.get("access") == "read"}
        except (OSError, ValueError, TimeoutError, AttributeError, KeyError, TypeError):
            return

    await asyncio.gather(*(inspect_site(site) for site in sites))
    for key in platform_capabilities:
        site = key.split()[0]
        value = statuses.get(site)
        if value in ("logged_in", "not_logged_in", "error", "unknown"):
            states[key] = value
        elif site not in statuses and key in cache.get(site, set()):
            states[key] = "public"
    return states


async def fetch_url(url, *, settings=None, authorized=None):
    """本机读取公开网页；执行前再次校验 URL/DNS/重定向并限制大小与类型。"""
    settings = settings or CrawlSettings.model_construct()
    target = httpx.URL(normalize_url(str(url)))
    validate_public_url(target)
    host_labels = set((target.host or "").lower().split("."))
    browser_site = next((key.split()[0] for key in (authorized or [])
                         if key not in BUILTIN_CAPABILITIES and " " in key
                         and key.split()[0].lower() in host_labels), None)
    if browser_site:
        # 只有用户已明确授权的本地站点能力才复用本机 OpenCLI 登录态。
        output = await _run_opencli(
            settings, "web", "read", "--url", str(target), "--stdout", "true",
            "--download-images", "false", "--frames", "none", "--site-session", "persistent",
        )
        header, separator, content = output.decode("utf-8", "replace").partition("\n\n---\n\n")
        if separator and content.strip():
            title = header.removeprefix("# ").strip() or str(target)
            return LocalItem(title=title[:1000], url=str(target), author="", source_excerpt="",
                             content=content.strip()[:500_000], published_at="").model_dump(mode="json")
    page = await fetch_url_page(
        url,
        timeout=float(getattr(settings, "timeout", 15.0) or 15.0),
        max_bytes=int(getattr(settings, "max_response_bytes", 2_000_000) or 2_000_000),
        max_redirects=3,
        user_agent=str(getattr(settings, "user_agent", "InterestRead/0.1") or "InterestRead/0.1"),
    )
    return LocalItem(
        title=(page.get("title") or str(url))[:1000],
        url=page.get("url") or url,
        author=(page.get("author") or "")[:256],
        source_excerpt=(page.get("source_excerpt") or "")[:4000],
        content=page.get("content") or "",
        published_at=(page.get("published_at") or "")[:80],
    ).model_dump(mode="json")


def _local_item_from_news(item):
    """把本机解析的资讯转换为有界的设备回传模型。"""
    def iso(value):
        return value.isoformat() if isinstance(value, datetime) else ""
    return LocalItem(
        title=item.title[:1000], url=str(item.url),
        author=(item.author or "")[:256], source_excerpt=item.source_excerpt[:4000],
        content=item.content[:500_000], published_at=iso(item.published_at)[:80],
        source_item_id=item.source_item_id, rank=item.rank, source_position=item.source_position,
        source_updated_at=iso(item.source_updated_at)[:80],
        version_summary=(item.version_summary or "")[:4000], observed_at=iso(item.observed_at)[:80],
    ).model_dump(mode="json")


async def collect_http_source(settings, descriptor):
    """在本机执行 NewsNow/RSS/Atom 采集；解析和返回均为有界数据。"""
    kind = descriptor.get("kind")
    source_data = descriptor.get("source") or {}
    timeout = float(getattr(settings, "timeout", 15.0) or 15.0)
    max_bytes = int(getattr(settings, "max_response_bytes", 2_000_000) or 2_000_000)
    user_agent = str(getattr(settings, "user_agent", "InterestRead/0.1") or "InterestRead/0.1")
    retries = max(0, int(getattr(settings, "retries", 2) or 0))
    wait_budget = max(4.0, float(getattr(settings, "local_collect_timeout", 30.0) or 30.0) - 4.0)
    attempts = retries + 1
    per_attempt = max(2.0, min(timeout, (wait_budget - (attempts - 1)) / attempts))
    for attempt in range(attempts):
        stats = ParseStats()
        try:
            if kind == "newsnow":
                source = NewsNowSource.model_validate(source_data)
                url = descriptor.get("url")
                params = descriptor.get("params") or {"id": source.id}
                headers = descriptor.get("headers") or {}
                body, final_url, _ = await fetch_http_resource(
                    url, params=params, headers=headers, timeout=per_attempt, max_bytes=max_bytes,
                    user_agent=user_agent,
                )
                parsed = parse_source(source, body, final_url, stats=stats)
            elif kind == "feed":
                source = RAJSource.model_validate(source_data)
                body, final_url, _ = await fetch_http_resource(
                    str(source.url), timeout=per_attempt, max_bytes=max_bytes, user_agent=user_agent,
                )
                parsed = parse_source(source, body, final_url or str(source.url), stats=stats)
            else:
                raise ValueError("不支持的 HTTP 来源类型")
            break
        except (httpx.TransportError, TimeoutError, OSError) as exc:
            try:
                exc._interestread_retries = attempt
            except Exception:
                pass
            if attempt + 1 >= attempts:
                raise
            await asyncio.sleep(min(2 ** attempt, 10))
    return [_local_item_from_news(item) for item in parsed[:100]]


async def execute_job(settings, allowed, task):
    """执行已领取任务并返回待回传字段；HTTP 来源使用批量 items，URL 读取保持单条。"""
    key = task["capability"]
    if key not in allowed and not (key == HTTP_COLLECT_CAPABILITY and FETCH_URL_CAPABILITY in allowed):
        raise ValueError("本机没有此只读能力")
    if key == HTTP_COLLECT_CAPABILITY:
        try:
            descriptor = json.loads(task.get("query") or "")
        except (TypeError, ValueError):
            raise ValueError("本机 HTTP 采集任务无效") from None
        if not isinstance(descriptor, dict):
            raise ValueError("本机 HTTP 采集任务无效")
        return {"items": await collect_http_source(settings, descriptor)}
    return {"items": await execute(settings, allowed, task)}


async def execute(settings, allowed, task):
    key = task["capability"]
    if key not in allowed and not (key == HTTP_COLLECT_CAPABILITY and FETCH_URL_CAPABILITY in allowed):
        raise ValueError("本机没有此只读能力")
    if key == FETCH_URL_CAPABILITY:
        url = task.get("url") or task.get("query")
        if not url or len(str(url)) > 4096:
            raise ValueError("本地 URL 读取目标无效")
        return [await fetch_url(url, settings=settings, authorized=task.get("authorized"))]
    if key == HTTP_COLLECT_CAPABILITY:
        # 兼容直接调用 execute 的调用方；run 使用 execute_job 取得完整回传字段。
        try:
            descriptor = json.loads(task.get("query") or "")
        except (TypeError, ValueError):
            raise ValueError("本机 HTTP 采集任务无效") from None
        if not isinstance(descriptor, dict):
            raise ValueError("本机 HTTP 采集任务无效")
        return await collect_http_source(settings, descriptor)
    if (await login_states(settings, [key]))[key] not in ("logged_in", "public"):
        raise ValueError("平台登录状态不可用")
    site, command = key.split()
    spec = json.loads(await _run_opencli(settings, site, command, "--help", "-f", "json"))
    if (spec.get("access") != "read" or spec.get("site") != site or spec.get("name") != command
            or any(option.get("required") for option in spec.get("command_options", []))):
        raise ValueError("本地命令不兼容")
    args = []
    positional = spec.get("positionals", [])
    if command == "search":
        query = (task.get("query") or "").strip()
        if (not query or len(query) > 500 or query.startswith(("-", "/", "~", "@", "\\"))
                or not query.isprintable() or len(positional) != 1
                or positional[0].get("name") not in ("keyword", "query", "keywords", "q", "term")):
            raise ValueError("不支持的搜索参数")
        args.append(query)
    elif any(arg.get("required") for arg in positional):
        raise ValueError("列表需要额外参数")
    limit = max(1, min(int(task["limit"]), 100))
    if any(option.get("name") == "limit" for option in spec.get("command_options", [])):
        args.extend(["--limit", str(limit)])
    payload = json.loads(await _run_opencli(settings, site, command, *args, "-f", "json"))
    if payload.get("ok") is not True or not isinstance(payload.get("data"), list):
        raise ValueError("平台未返回列表")
    items = []
    for row in payload["data"][:limit]:
        if not isinstance(row, dict):
            continue
        fields = {field: row[field] for field in LocalItem.model_fields if isinstance(row.get(field), str)}
        fields.setdefault("title", row.get("name"))
        fields.setdefault("url", row.get("link"))
        try:
            item = LocalItem.model_validate(fields)
            if not item.url.username and not item.url.password:
                items.append(item.model_dump(mode="json"))
        except ValueError:
            continue
    if payload["data"] and not items:
        raise ValueError("没有带标题与原文链接的资讯")
    return items


def _job_target(job):
    capability = str(job.get("capability") or "")
    if capability == FETCH_URL_CAPABILITY:
        return redact(str(job.get("url") or job.get("query") or ""))
    if capability == HTTP_COLLECT_CAPABILITY:
        try:
            descriptor = json.loads(job.get("query") or "{}")
            return redact(str(descriptor.get("url") or capability))
        except (TypeError, ValueError, AttributeError):
            return capability
    return "opencli:" + capability


def _job_context(job):
    capability = job.get("capability")
    if capability == HTTP_COLLECT_CAPABILITY:
        try:
            descriptor = json.loads(job.get("query") or "{}")
            source = descriptor.get("source") or {}
            return {"source_id": source.get("id"), "kind": descriptor.get("kind")}
        except (TypeError, ValueError, AttributeError):
            return {}
    if capability not in (FETCH_URL_CAPABILITY, None):
        return {"source_id": capability}
    return {}


async def _run_connected(server, token, settings, allowed, bridge, has_cli, catalog_ok):
    async with httpx.AsyncClient(base_url=server, headers={"Authorization": "Bearer " + token},
                                 trust_env=False, timeout=20) as client:
        async def exchange(**kwargs):
            data = DeviceExchange(**kwargs).model_dump(mode="json", exclude_none=True)
            result = await client.post("/api/device/exchange", json=data)
            if result.status_code == 401:
                raise DeviceTokenInvalid("设备令牌无效或已解绑")
            result.raise_for_status()
            return result.json()

        state = {"allowed": allowed, "public_cache": {}, "force_check": False}
        network_errors = (httpx.TransportError, httpx.HTTPStatusError, OSError, ValueError, TimeoutError)

        async def sync_loop():
            nonlocal bridge, has_cli, catalog_ok
            next_sync = next_check = 0
            previous = None
            while True:
                try:
                    if time.monotonic() >= next_sync:
                        if next_sync and (has_cli := bool(find_cli())):
                            try:
                                discovered = await discover(settings)
                                catalog_ok = True
                            except (OSError, TimeoutError, ValueError, KeyError, TypeError, AttributeError) as exc:
                                log_exception_once(
                                    logger, "catalog_failed", exc, level=logging.WARNING,
                                    stage="device_sync", request_target="opencli list",
                                    retry_count=0, context={"component": "local_worker"})
                                catalog_ok = False
                                discovered = state["allowed"]
                            for capability in BUILTIN_CAPABILITIES:
                                if capability not in discovered:
                                    discovered.append(capability)
                            state["allowed"] = discovered
                        state["public_cache"].clear()
                        next_sync = time.monotonic() + (600 if catalog_ok else 30)
                        next_check = 0
                    if time.monotonic() >= next_check or state["force_check"]:
                        current = state["allowed"]
                        states = await login_states(settings, current, state["public_cache"])
                        if previous is not None:
                            bridge = await bridge_status(settings) if has_cli else "missing"
                        if has_cli and not catalog_ok:
                            bridge = "error"
                        if bridge != "connected":
                            states = {k: "unknown" if v == "logged_in" else v for k, v in states.items()}
                        await exchange(capabilities=current, login_status=states, bridge=bridge)
                        if previous != (bridge, states):
                            available = sum(s in ("logged_in", "public") for s in states.values())
                            print(f"OpenCLI {bridge}，已同步 {len(current)} 项能力，可用 {available} 项", flush=True)
                            previous = (bridge, states)
                        else:
                            logger.debug("设备状态未变化")
                        next_check = time.monotonic() + 90
                        state["force_check"] = False
                except DeviceTokenInvalid:
                    raise
                except network_errors as exc:
                    log_exception_once(
                        logger, "device_sync_failed", exc, level=logging.WARNING,
                        stage="device_sync", request_target="/api/device/exchange",
                        retry_count=0, context={"component": "local_worker"})
                    await asyncio.sleep(3)
                await asyncio.sleep(0.5)

        http_gate = asyncio.Semaphore(HTTP_SLOT_CONCURRENCY)
        opencli_lock = asyncio.Lock()

        async def slot(scope, builtin):
            pending = None
            while True:
                try:
                    if pending:
                        await exchange(**pending)
                        pending = None
                    job = await exchange(claim_scope=scope)
                    if not job:
                        await asyncio.sleep(0.2)
                        continue
                    pending = {"job_id": job["job_id"], "claim": job["claim"]}
                    if job.get("run_id"):
                        pending["run_id"] = job["run_id"]
                    if job.get("execution_version") is not None:
                        pending["execution_version"] = job["execution_version"]
                    capability = job.get("capability")
                    if capability == FETCH_URL_CAPABILITY:
                        pending["url"] = job.get("url") or job.get("query")
                    started = time.perf_counter()
                    headers = {"traceparent": job["traceparent"]} if job.get("traceparent") else None
                    with span("local.collect", run_id=job.get("run_id"), headers=headers) as current:
                        try:
                            if builtin:
                                async with http_gate:
                                    outcome = await execute_job(settings, state["allowed"], job)
                                pending.update(items=outcome.get("items", []), ok=True)
                            else:
                                # 单一 platform slot + 浏览器会话锁：OpenCLI 始终串行。
                                async with opencli_lock:
                                    items = await execute(settings, state["allowed"], job)
                                pending.update(items=items, ok=True)
                            pending["traceparent"] = current_traceparent()
                        except Exception as exc:
                            if not builtin:
                                state["force_check"] = True
                            elapsed = round((time.perf_counter() - started) * 1000, 3)
                            context = {
                                "component": "local_worker", "capability": capability,
                                "job_id": str(job.get("job_id")),
                                **_job_context(job),
                            }
                            if not log_exception_once(
                                logger, "local_collect_failed", exc, run_id=job.get("run_id"),
                                level=logging.ERROR, stage="local_collect",
                                request_target=_job_target(job), duration_ms=elapsed,
                                retry_count=int(getattr(exc, "_interestread_retries", 0) or 0),
                                context=context,
                            ):
                                log_event(logger, logging.WARNING, "local_collect_failed",
                                          run_id=job.get("run_id"), error_type=type(exc).__name__,
                                          duration_ms=elapsed)
                            pending.update(items=[], ok=False,
                                           error_type=type(exc).__name__,
                                           traceparent=current_traceparent())
                except DeviceTokenInvalid:
                    raise
                except network_errors as exc:
                    log_exception_once(
                        logger, "device_sync_failed", exc, level=logging.WARNING,
                        stage="device_sync", request_target="/api/device/exchange",
                        retry_count=0, context={"component": "local_worker"})
                    await asyncio.sleep(5)

        try:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(sync_loop())
                for _ in range(HTTP_SLOT_CONCURRENCY):
                    tasks.create_task(slot("builtin", True))
                tasks.create_task(slot("platform", False))
        except BaseExceptionGroup as group:
            invalid = group.subgroup(DeviceTokenInvalid)
            if invalid is not None:
                raise invalid.exceptions[0] from None
            raise


async def run(server, list_only=False, *, open_browser=True):
    settings = CrawlSettings.model_construct()
    has_cli = bool(find_cli())
    bridge = await bridge_status(settings) if has_cli else "missing"
    catalog_ok = True
    try:
        allowed = await discover(settings) if has_cli else []
    except (OSError, TimeoutError, ValueError, KeyError, TypeError, AttributeError) as exc:
        log_exception_once(logger, "catalog_failed", exc, level=logging.WARNING,
                           stage="device_sync", request_target="opencli list",
                           retry_count=0, context={"component": "local_worker"})
        allowed = []
        catalog_ok = False
        bridge = "error"
    for capability in BUILTIN_CAPABILITIES:
        if capability not in allowed:
            allowed.append(capability)
    if list_only:
        print("\n".join(allowed))
        return
    if has_cli:
        print(f"本机发现 {len(allowed) - len(BUILTIN_CAPABILITIES)} 个 OpenCLI 只读候选能力，"
              "并启用本机 HTTP/Feed 采集和 URL 读取。", flush=True)
    else:
        print("未找到 OpenCLI，仍启用本机 HTTP/Feed 采集和 URL 读取能力。", flush=True)
    url = httpx.URL(server)
    if url.scheme != "https" and not (url.scheme == "http" and url.host in ("localhost", "127.0.0.1", "::1")):
        raise SystemExit("远程连接须使用 HTTPS")
    identity = load_device_identity()
    save_device_identity(identity)
    while True:
        if not identity.get("token"):
            try:
                paired = await pair_device(server, identity, open_browser=open_browser)
            except (PairingUnavailable, httpx.HTTPError, OSError) as exc:
                log_event(logger, logging.WARNING, "device_pair_failed",
                          error_type=type(exc).__name__)
                print(f"本机设备尚未连接：{exc}", flush=True)
                return
            identity.update(token=paired["token"], device_id=paired.get("device_id"), server=server)
            save_device_identity(identity)
        try:
            await _run_connected(server, identity["token"], settings, allowed, bridge,
                                 has_cli, catalog_ok)
            return
        except DeviceTokenInvalid:
            identity["token"] = None
            identity["device_id"] = None
            save_device_identity(identity)
            print("设备凭证已失效，正在重新连接…", flush=True)


if __name__ == "__main__":
    configure_logging("local_worker", stream=True)
    parser = argparse.ArgumentParser()
    parser.add_argument("server", nargs="?", default="http://127.0.0.1:8000")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--no-browser", action="store_true")
    options = parser.parse_args()
    asyncio.run(run(options.server, options.list, open_browser=not options.no_browser))
