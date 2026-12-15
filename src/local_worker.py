"""个人设备运行 python -m src.local_worker 服务地址。凭证由终端输入，登录态留在本机。"""
import argparse
import asyncio
import getpass
import json
import os
from pathlib import Path
import re
import shutil
import sys
import time

import httpx

from config.crawl_settings import CrawlSettings
from src.news.collect import _run_opencli
from src.schemas import DeviceExchange, LocalItem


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
    states = dict.fromkeys(capabilities, "unknown")
    if not capabilities:
        return states
    sites = sorted({key.split()[0] for key in capabilities})
    try:
        result = json.loads(await _run_opencli(settings, "auth", "status", "--site", ",".join(sites),
            "--timeout", "4", "--concurrency", "5", "-f", "json"))
        if result.get("ok") is not True or not isinstance(result.get("data"), list):
            return states
        statuses = {row["site"]: row["status"].replace("-", "_") for row in result["data"]}
    except (OSError, ValueError, TimeoutError, AttributeError, KeyError, TypeError):
        return dict.fromkeys(capabilities, "error")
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
    for key in capabilities:
        site = key.split()[0]
        value = statuses.get(site)
        if value in ("logged_in", "not_logged_in", "error", "unknown"):
            states[key] = value
        elif site not in statuses and key in cache.get(site, set()):
            states[key] = "public"
    return states


async def execute(settings, allowed, task):
    key = task["capability"]
    if key not in allowed:
        raise ValueError("本机没有此只读能力")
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


async def run(server, list_only=False, *, token_stdin=False):
    if not find_cli():
        raise SystemExit("未找到 OpenCLI，请在安装它的终端启动 Worker")
    settings = CrawlSettings.model_construct()
    allowed = await discover(settings)
    if list_only:
        print("\n".join(allowed))
        return
    print(f"本机发现 {len(allowed)} 个 OpenCLI 只读候选能力。", flush=True)
    url = httpx.URL(server)
    if url.scheme != "https" and not (url.scheme == "http" and url.host in ("localhost", "127.0.0.1", "::1")):
        raise SystemExit("远程连接须使用 HTTPS")
    token = (sys.stdin.readline() if token_stdin else getpass.getpass("设备令牌：")).strip()
    if not token:
        print("未提供设备令牌，跳过设备同步与任务领取。")
        return
    async with httpx.AsyncClient(base_url=server, headers={"Authorization": "Bearer " + token},
                                 trust_env=False, timeout=15) as client:
        async def exchange(**kwargs):
            data = DeviceExchange(**kwargs).model_dump(mode="json", exclude_none=True)
            result = await client.post("/api/device/exchange", json=data)
            if result.status_code == 401:
                raise SystemExit("设备令牌无效或已解绑")
            result.raise_for_status()
            return result.json()

        next_sync = next_check = 0
        public_cache = {}
        pending = None
        while True:
            try:
                if pending:
                    await exchange(**pending)
                    pending = None
                if time.monotonic() >= next_sync:
                    if next_sync:
                        allowed = await discover(settings)
                    public_cache.clear()
                    next_sync = time.monotonic() + 600
                    next_check = 0
                if time.monotonic() >= next_check:
                    states = await login_states(settings, allowed, public_cache)
                    await exchange(capabilities=allowed, login_status=states)
                    available = sum(s in ("logged_in", "public") for s in states.values())
                    print(f"已同步 {len(allowed)} 项能力，登录状态允许 {available} 项")
                    next_check = time.monotonic() + 90
                job = await exchange()
                if not job:
                    await asyncio.sleep(2)
                    continue
                pending = {"job_id": job["job_id"], "claim": job["claim"]}
                try:
                    pending.update(items=await execute(settings, allowed, job), ok=True)
                except Exception as exc:
                    next_check = 0
                    print("采集失败", type(exc).__name__)
                    pending.update(items=[], ok=False)
            except (httpx.TransportError, httpx.HTTPStatusError, OSError, ValueError, TimeoutError) as exc:
                print("设备同步失败，稍后重试", type(exc).__name__)
                await asyncio.sleep(5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("server", nargs="?", default="http://127.0.0.1:8000")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--token-stdin", action="store_true", help=argparse.SUPPRESS)
    options = parser.parse_args()
    asyncio.run(run(options.server, options.list, token_stdin=options.token_stdin))
