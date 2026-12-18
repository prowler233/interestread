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
from src.news.page_fetch import concise_excerpt, fetch_http_resource, fetch_url_page, validate_public_url
from src.news.collect import _run_opencli
from src.news.parse import (OpenCliAuthError, OpenCliCommandUnavailable, OpenCliError, SourceError, ParseStats,
                            normalize_url, opencli_auth_failure, parse_source)
from src.schemas import DeviceExchange, LocalItem
from src.tracing import (
    current_traceparent, log_event, log_exception_once, redact, span,
)
from src.logging_setup import configure_logging
from src.service.device_diagnostics_service import ConnectionJournal, connection_reason

FETCH_URL_CAPABILITY = "fetch_url"
HTTP_COLLECT_CAPABILITY = "http_collect"
BUILTIN_CAPABILITIES = (FETCH_URL_CAPABILITY, HTTP_COLLECT_CAPABILITY)
HTTP_SLOT_CONCURRENCY = 4
LOGIN_STATUS_TTL_SECONDS = 600
AUTH_FAILURE_COOLDOWN_SECONDS = 600


logger = logging.getLogger(__name__)


def record_connection_failure(journal, reason, **details):
    try:
        journal.record(reason, **details)
    except (OSError, ValueError):
        logger.warning("connection_journal_write_failed")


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
            "client_id": identity["client_id"], "name": identity["name"], "local": True})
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


def probe_error(exc):
    # Never persist CLI output or exception messages: they may contain credentials.
    return "timeout" if isinstance(exc, TimeoutError) else "cli_missing" if isinstance(exc, FileNotFoundError) else "command_failed" if isinstance(exc, SourceError) else "invalid_response" if isinstance(exc, (ValueError, KeyError, TypeError, AttributeError)) else "command_failed"


_BROWSER_CONNECTION_ERROR = re.compile(
    r"BROWSER_CONNECT|BROWSER_|Detached while handling command|Pre-navigation.*failed|"
    r"browser extension|about:blank|Target closed|Session closed|daemon.*(?:stopp|unreach)|"
    r"ECONNREFUSED|此命令需要已连接的浏览器扩展", re.I)


def _is_browser_connection_error(exc):
    return isinstance(exc, (OpenCliError, OpenCliCommandUnavailable)) and bool(
        _BROWSER_CONNECTION_ERROR.search(str(exc)))


async def bridge_status(settings, errors=None):
    """读取 OpenCLI 诊断结果，忽略浏览器配置、身份等其他字段。"""
    try:
        result = json.loads(await _run_opencli(settings, "doctor"))
        data = result["data"]
        if result.get("ok") is not True or data.get("daemonRunning") is not True:
            if errors is not None:
                errors["bridge"] = "daemon_stopped" if data.get("daemonRunning") is False else "command_failed"
            return "error"
        if data.get("extensionConnected") is not True:
            if errors is not None:
                errors["bridge"] = "extension_disconnected"
            return "disconnected"
        return "connected"
    except (OSError, TimeoutError, ValueError, KeyError, TypeError, AttributeError) as exc:
        if errors is not None:
            errors["bridge"] = probe_error(exc)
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


async def login_states(settings, capabilities, public_cache=None, errors=None):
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
            if errors is not None:
                errors["auth"] = "invalid_response"
            return states
        statuses = {row["site"]: row["status"].replace("-", "_") for row in result["data"]}
    except (OSError, ValueError, TimeoutError, AttributeError, KeyError, TypeError) as exc:
        if errors is not None:
            errors["auth"] = probe_error(exc)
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
    if errors is not None:
        for key in platform_capabilities:
            if states[key] in ("unknown", "error"):
                errors[key] = "no_login_probe" if key.split()[0] not in statuses else "status_unknown" if states[key] == "unknown" else "command_failed"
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
        # 只有用户已明确授权的本地站点能力才复用本机 OpenCLI 登录态；浏览器命令
        # detached/超时/登录态失效时退回普通公开 HTTP 读取，避免让单条元数据补全整条失败。
        try:
            output = await _run_opencli(
                settings, "web", "read", "--url", str(target), "--stdout", "true",
                "--download-images", "false", "--frames", "none", "--site-session", "persistent",
            )
            header, separator, content = output.decode("utf-8", "replace").partition("\n\n---\n\n")
            if separator and content.strip():
                title = header.removeprefix("# ").strip() or str(target)
                content_text = content.strip()
                return LocalItem(title=title[:1000], url=str(target), author="",
                                 source_excerpt=concise_excerpt(content_text, 600),
                                 content=content_text[:500_000], published_at="").model_dump(mode="json")
        except (OpenCliError, TimeoutError):
            pass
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


def _spec_option_names(spec):
    names = set()
    for option_key in ("command_options", "options", "args"):
        for option in spec.get(option_key, []) or []:
            if isinstance(option, dict) and option.get("name"):
                names.add(str(option["name"]))
    return names


def _pagination_option_name(spec):
    names = _spec_option_names(spec)
    return next((name for name in ("page", "offset", "start") if name in names), None)


def _search_limit_cap(spec):
    """从 --help 的 limit 说明读取平台上限（如 arxiv 25、1point3acres 50、weibo 50）。

    非分页来源首轮要取“全部”，但不能超过命令自身的 limit 上限，否则会得到
    ARGUMENT: limit must be <= N。把说明中的上限提出来并夹在全局 100 条以内。
    """
    for option_key in ("command_options", "options", "args"):
        for option in spec.get(option_key, []) or []:
            if not isinstance(option, dict) or option.get("name") != "limit":
                continue
            help_text = str(option.get("help") or "")
            if not re.search(r"max|maximum|最多|上限|≤|<=|限制", help_text, re.I):
                continue
            numbers = [int(value) for value in re.findall(r"\d+", help_text)]
            if numbers:
                return max(1, min(100, max(numbers)))
    return 100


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


async def execute(settings, allowed, task, *, login_status=None, bridge=None, specs=None):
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
    status = login_status if login_status is not None else (await login_states(settings, [key]))[key]
    if status not in ("logged_in", "not_logged_in", "public"):
        raise OpenCliCommandUnavailable("平台登录状态不可用")
    site, command = key.split()
    spec = specs.get(key) if specs is not None else None
    if spec is None:
        spec = json.loads(await _run_opencli(settings, site, command, "--help", "-f", "json"))
        if specs is not None:
            specs[key] = spec
    if (spec.get("access") != "read" or spec.get("site") != site or spec.get("name") != command
            or any(option.get("required") for option in spec.get("command_options", []))):
        raise OpenCliCommandUnavailable("本地命令不兼容")
    if spec.get("browser") is True and bridge not in (None, "connected"):
        raise OpenCliCommandUnavailable("此命令需要已连接的浏览器扩展")
    args = []
    positional = spec.get("positionals", [])
    option_names = _spec_option_names(spec)
    cursor = task.get("cursor") if isinstance(task.get("cursor"), dict) else None
    pagination_option = _pagination_option_name(spec) if cursor is not None else None
    if cursor is not None and pagination_option is None and int(cursor.get("page", 0) or 0) > 0:
        # 该来源不支持平台原生分页；首轮结果已由服务端写入 Redis，后续页从缓存读，不再重复搜索。
        return []
    if command == "search":
        query = (task.get("query") or "").strip()
        if len(positional) != 1 or positional[0].get("name") not in ("keyword", "query", "keywords", "q", "term"):
            raise OpenCliCommandUnavailable("当前命令不支持单关键词站内搜索")
        if (not query or len(query) > 500 or query.startswith(("-", "/", "~", "@", "\\"))
                or not query.isprintable()):
            raise ValueError("不支持的搜索参数")
        args.append(query)
    elif any(arg.get("required") for arg in positional):
        raise OpenCliCommandUnavailable("列表命令需要额外参数")
    limit = max(1, min(int(task["limit"]), 100, _search_limit_cap(spec)))
    if cursor is not None:
        page = max(0, int(cursor.get("page", 0) or 0))
        page_size = max(1, int(cursor.get("page_size", 5) or 5))
        fallback_limit = max(1, min(int(cursor.get("limit", 15) or 15), 100))
        if pagination_option is not None:
            # page 从 1 开始；offset/start 从 0 开始，步长为每页条数。
            value = page + 1 if pagination_option == "page" else page * page_size
            args.extend(["--" + pagination_option, str(value)])
            limit = min(limit, page_size)
        else:
            limit = min(limit, fallback_limit)
    if "limit" in option_names:
        args.append("--limit"); args.append(str(limit))
    if spec.get("browser") is True:
        # 默认 ephemeral 每次新建并释放标签页，窗口会停在 about:blank 且站点登录态
        # 不能跨查询复用；persistent 复用该站点的暖标签页/登录状态，延长会话缓存。
        args.extend(["--site-session", "persistent"])
    try:
        payload = json.loads(await _run_opencli(settings, site, command, *args, "-f", "json"))
    except json.JSONDecodeError:
        raise OpenCliCommandUnavailable("平台未返回可解析的列表") from None
    if not isinstance(payload, dict) or payload.get("ok") is not True or not isinstance(payload.get("data"), list):
        if opencli_auth_failure(json.dumps(payload, ensure_ascii=False)):
            raise OpenCliAuthError("OpenCLI 未登录或登录已失效")
        raise OpenCliCommandUnavailable("平台未返回可解析的列表")
    items = []
    for row in payload["data"][:limit]:
        if not isinstance(row, dict):
            continue
        try:
            item = LocalItem.model_validate(_search_row_item(row))
            if not item.url.username and not item.url.password:
                items.append(item.model_dump(mode="json"))
        except ValueError:
            continue
    # 返回了列表但条目都不合格（缺标题/链接等）属于正常过滤，按空结果回传，不报采集错误。
    return items


SEARCH_TITLE_FIELDS = ("title", "name", "label", "subject", "word", "question", "summary",
                       "package", "gem", "artifact", "track", "image", "coordinate")
SEARCH_URL_FIELDS = ("url", "link", "item_url", "projectUrl", "repository", "uri", "href")
SEARCH_EXCERPT_FIELDS = ("description", "desc", "summary", "snippet", "abstract", "excerpt",
                        "intro", "content", "text", "selftext", "definition", "info",
                        "preview", "matchText", "bio", "digest", "brief")
SEARCH_AUTHOR_FIELDS = ("author", "from", "fromName", "username", "handle", "developer",
                        "publisher", "company", "artist", "seller_name", "brand", "authors")
SEARCH_DATE_FIELDS = ("published_at", "publishedAt", "pubDate", "publish_date", "published_date",
                      "published", "pubdate_ts", "published_ts", "timestamp", "date", "updated",
                      "updatedAt", "updated_at", "created", "created_at", "createdAt", "time")


def _first_search_text(row, keys, limit):
    for key in keys:
        value = row.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            value = str(value)
        if isinstance(value, str) and value.strip():
            return value.strip()[:limit]
    return ""


def _search_row_item(row):
    """把不同 OpenCLI 搜索命令的列名映射到统一 LocalItem。"""
    fields = {field: row[field] for field in LocalItem.model_fields if isinstance(row.get(field), str)}
    if not fields.get("title"):
        fields["title"] = _first_search_text(row, SEARCH_TITLE_FIELDS, 1000)
    if not fields.get("title"):
        # 社交/短视频搜索只有 text/desc/content，没有独立 title 列，用正文首段作标题。
        fields["title"] = _first_search_text(row, SEARCH_EXCERPT_FIELDS, 1000)
    if not fields.get("url"):
        fields["url"] = _first_search_text(row, SEARCH_URL_FIELDS, 4096)
    if not fields.get("source_excerpt"):
        fields["source_excerpt"] = _first_search_text(row, SEARCH_EXCERPT_FIELDS, 4000)
    if not fields.get("author"):
        fields["author"] = _first_search_text(row, SEARCH_AUTHOR_FIELDS, 256)
    if not fields.get("source_item_id"):
        for key in ("id", "key", "qid", "asin", "bookId", "bvid", "symbol"):
            value = row.get(key)
            if isinstance(value, (str, int, float)) and not isinstance(value, bool) and str(value).strip():
                fields["source_item_id"] = str(value).strip()[:256]
                break
    if not fields.get("published_at"):
        published = row.get("published_at")
        if not isinstance(published, str) or not published.strip():
            for key in SEARCH_DATE_FIELDS:
                value = row.get(key)
                if isinstance(value, bool) or value in (None, ""):
                    continue
                if isinstance(value, (int, float)) or (isinstance(value, str) and value.strip().isdigit()):
                    try:
                        published = datetime.fromtimestamp(int(float(value)), UTC).isoformat()
                    except (ValueError, OSError, OverflowError):
                        continue
                    break
                if isinstance(value, str):
                    published = value.strip()[:80]
                    break
        if isinstance(published, str) and published.strip():
            fields["published_at"] = published.strip()[:80]
    return fields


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
        journal = ConnectionJournal(credential_path(), server)
        async def exchange(**kwargs):
            try:
                pending_events = journal.pending()[:50]
            except (OSError, ValueError):
                pending_events = []
                logger.warning("connection_journal_read_failed")
            data = DeviceExchange(**kwargs, connection_events=pending_events).model_dump(mode="json", exclude_none=True)
            try:
                result = await client.post("/api/device/exchange", json=data)
                result.raise_for_status()
                response = result.json()
            except (httpx.HTTPError, OSError, ValueError, TimeoutError) as exc:
                status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
                record_connection_failure(journal, connection_reason(exc), http_status=status)
                if status == 401:
                    raise DeviceTokenInvalid("设备令牌无效或已解绑") from None
                raise
            if pending_events:
                try:
                    journal.acknowledge(pending_events)
                except (OSError, ValueError):
                    logger.warning("connection_journal_ack_failed")
            return response

        state = {"allowed": allowed, "public_cache": {}, "force_check": False,
                 "states": {}, "checked": 0, "auth_failed": {}, "specs": {}}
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
                        state["specs"].clear()
                        next_sync = time.monotonic() + (600 if catalog_ok else 30)
                        next_check = 0
                    if time.monotonic() >= next_check or state["force_check"]:
                        current = state["allowed"]
                        errors = {}
                        states = await login_states(settings, current, state["public_cache"], errors)
                        stamp = time.monotonic()
                        for capability, until in list(state["auth_failed"].items()):
                            if until > stamp and capability in states:
                                states[capability] = "not_logged_in"
                                errors[capability] = "login_required"
                            elif until <= stamp:
                                del state["auth_failed"][capability]
                        state.update(states=states, checked=stamp)
                        bridge = await bridge_status(settings, errors) if has_cli else "missing"
                        if not has_cli:
                            errors["bridge"] = "cli_missing"
                        if has_cli and not catalog_ok:
                            bridge = "error"
                        if not catalog_ok:
                            errors["catalog"] = "catalog_failed"
                        await exchange(capabilities=current, login_status=states, bridge=bridge, connection_errors=errors)
                        if previous != (bridge, states):
                            available = sum(
                                status in ("logged_in", "not_logged_in", "public")
                                and errors.get(key) != "login_required"
                                for key, status in states.items())
                            print(f"OpenCLI {bridge}，已同步 {len(current)} 项能力，可用 {available} 项", flush=True)
                            previous = (bridge, states)
                        else:
                            logger.debug("设备状态未变化")
                        next_check = time.monotonic() + LOGIN_STATUS_TTL_SECONDS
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
            nonlocal bridge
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
                                    stamp = time.monotonic()
                                    status = state["states"].get(capability) if stamp - state["checked"] < LOGIN_STATUS_TTL_SECONDS else None
                                    if state["auth_failed"].get(capability, 0) > stamp:
                                        raise OpenCliAuthError("此平台命令要求登录")
                                    items = await execute(settings, state["allowed"], job,
                                                          login_status=status, bridge=bridge, specs=state["specs"])
                                pending.update(items=items, ok=True)
                                if job.get("cursor") is not None:
                                    spec = state["specs"].get(capability)
                                    pending["pagination"] = bool(spec and _pagination_option_name(spec))
                            pending["traceparent"] = current_traceparent()
                        except Exception as exc:
                            if not builtin and isinstance(exc, OpenCliAuthError):
                                state["auth_failed"][capability] = time.monotonic() + AUTH_FAILURE_COOLDOWN_SECONDS
                                state["force_check"] = True
                            elif not builtin and _is_browser_connection_error(exc):
                                # doctor 之前显示 connected，但单站点标签页可能在执行前 detached。
                                # 立刻视为连接不可用并强制重新 doctor，阻止后续任务继续打这个连接。
                                bridge = "error"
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
                                attempts=int(getattr(exc, "_interestread_retries", 0) or 0) + 1,
                                http_status=getattr(getattr(exc, "response", None), "status_code", None),
                                context=context,
                            ):
                                log_event(logger, logging.WARNING, "local_collect_failed",
                                          run_id=job.get("run_id"), error_type=type(exc).__name__,
                                          duration_ms=elapsed)
                            pending.update(items=[], ok=False,
                                           error_type=type(exc).__name__,
                                           error_reason=redact(str(exc) or (
                                               "本机采集请求超时" if isinstance(exc, (TimeoutError, httpx.TimeoutException))
                                               else type(exc).__name__))[:1000],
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
    journal = ConnectionJournal(credential_path(), server)
    while True:
        if not identity.get("token"):
            try:
                paired = await pair_device(server, identity, open_browser=open_browser)
            except (PairingUnavailable, httpx.HTTPError, OSError) as exc:
                log_event(logger, logging.WARNING, "device_pair_failed",
                          error_type=type(exc).__name__)
                record_connection_failure(journal, "pairing_failed")
                print("本机设备尚未连接，5 秒后重新尝试配对。", flush=True)
                await asyncio.sleep(5)
                continue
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


async def run_resilient(server, list_only=False, *, open_browser=True):
    """Recover unexpected coroutine failures even when launched without ./start."""
    failures = 0
    journal = ConnectionJournal(credential_path(), server)
    while True:
        started = time.monotonic()
        try:
            return await run(server, list_only, open_browser=open_browser)
        except Exception:
            if list_only:
                raise
            failures = 0 if time.monotonic() - started >= 60 else failures
            failures += 1
            delay = min(60, 2 ** min(failures - 1, 6))
            record_connection_failure(journal, "worker_crashed")
            logger.error("local_worker_unexpected_failure")
            print(f"本机客户端运行异常，{delay} 秒后重新连接。", flush=True)
            await asyncio.sleep(delay)


if __name__ == "__main__":
    configure_logging("local_worker", stream=True)
    parser = argparse.ArgumentParser()
    parser.add_argument("server", nargs="?", default="http://127.0.0.1:8000")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--no-browser", action="store_true")
    options = parser.parse_args()
    asyncio.run(run_resilient(options.server, options.list, open_browser=not options.no_browser))
