"""本机 OpenCLI 按站点串行，以及标签页、Bridge、平台故障的有界恢复。"""
import asyncio
import json
import re
from uuid import uuid4

import httpx

from src.sources.errors import OpenCliAuthError, OpenCliCommandUnavailable, OpenCliError, SourceError, opencli_auth_failure
from src.telemetry.tracing import redact


class OpenCliConnectionUnavailable(OpenCliCommandUnavailable):
    """两次等待后连接仍未恢复；本轮任务不再使用此来源。"""


_TAB_ERROR = re.compile(
    r"Detached while handling command|detached_mid_command|Target closed|Session closed|"
    r"Page not found|stale page identity|No tab with id|tab.*(?:closed|not found)|"
    r"frame.*detached|about:blank", re.I)
_BRIDGE_ERROR = re.compile(
    r"extension.*(?:not connected|disconnect|unavailable)|"
    r"browser bridge.*(?:unavailable|disconnect)|daemon.*(?:stopp|unreach|unavail)|"
    r"ECONNREFUSED|browser extension|此命令需要已连接的浏览器扩展", re.I)


def error_scope(exc):
    if isinstance(exc, httpx.TransportError):
        return "bridge"
    if isinstance(exc, OpenCliAuthError):
        return "platform"
    if isinstance(exc, OpenCliError):
        if _BRIDGE_ERROR.search(str(exc)):
            return "bridge"
        code = getattr(exc, "code", "").upper()
        if code in ("TAB_CLOSED", "TARGET_CLOSED", "SESSION_CLOSED", "STALE_PAGE", "PAGE_NOT_FOUND") or _TAB_ERROR.search(str(exc)):
            return "tab"
        if code == "BROWSER_CONNECT" or "BROWSER_CONNECT" in str(exc):
            return "bridge"
    return "platform"


def opencli_failure(output: bytes, error_output: bytes, exit_code: int) -> bytes:
    """解释 OpenCLI 的结构化错误（它把 ok:false JSON 写到 stdout，而非 stderr）。

    空结果不是采集故障；登录/权限错误要转换为 OpenCliAuthError，让上层停止重试并明确提示；
    其余错误保留 code/message/hint，避免界面只剩“退出码 1/66/77”无从排查。
    """
    stdout = output.decode("utf-8", "replace").strip()
    stderr = error_output.decode("utf-8", "replace").strip()
    payload = None
    try:
        candidate = json.loads(stdout)
        if isinstance(candidate, dict):
            payload = candidate
    except (ValueError, TypeError):
        pass
    error = payload.get("error") if isinstance(payload, dict) else None
    if not isinstance(error, dict):
        error = {}
    code = str(error.get("code") or "")
    message = str(error.get("message") or "").strip()
    hint = str(error.get("hint") or "").strip()
    detail = " ".join(part for part in (code, message, hint, stderr) if part)
    if (code in ("AUTH_REQUIRED", "LOGIN_REQUIRED", "UNAUTHORIZED")
            or exit_code == 77 or opencli_auth_failure(detail)):
        raise OpenCliAuthError("OpenCLI 未登录或登录已失效")
    if code in ("EMPTY_RESULT", "NOT_FOUND") or exit_code == 66:
        # OpenCLI 用 66/EMPTY_RESULT 表示没有符合搜索条件的结果，这是正常空来源。
        return json.dumps({"ok": True, "data": []}).encode()
    if code == "TIMEOUT" or exit_code == 75:
        raise TimeoutError("本机 OpenCLI 命令超时")
    reason = f"OpenCLI 命令执行失败（退出码 {exit_code}）"
    if code:
        reason += f" {code}"
    if message:
        reason += f"：{message}"
    if hint:
        reason += f"；{hint}"
    failure = OpenCliError(redact(reason)[:600])
    failure.code = code
    raise failure


async def run_opencli(settings, *args):
    """在本机运行 OpenCLI 只读命令，返回受大小限制的 stdout。"""
    process = await asyncio.create_subprocess_exec(
        "opencli", *args,
        stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )

    async def read(stream, limit, *, raise_on_limit):
        data = bytearray()
        if stream is None:
            return b""
        while chunk := await stream.read(65536):
            if len(data) + len(chunk) > limit:
                if raise_on_limit:
                    raise SourceError("OpenCLI 输出超过大小限制")
                data.extend(chunk[:max(0, limit - len(data))])
                continue
            data.extend(chunk)
        return bytes(data)

    try:
        async with asyncio.timeout(settings.platforms.timeout):
            output, error_output = await asyncio.gather(
                read(process.stdout, settings.max_response_bytes, raise_on_limit=True),
                read(process.stderr, 8192, raise_on_limit=False),
            )
            exit_code = await process.wait()
            if exit_code != 0:
                return opencli_failure(output, error_output, exit_code)
            return output
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()


async def read_bridge_connection():
    """恢复等待后只读连接状态；不启动 daemon、不运行 doctor 或修复命令。"""
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=5) as client:
            response = await client.get("http://127.0.0.1:19825/status", headers={"X-OpenCLI": "1"})
            response.raise_for_status()
            data = response.json()
        return "connected" if isinstance(data, dict) and data.get("extensionConnected") is True else "disconnected"
    except (httpx.HTTPError, ValueError):
        return "error"


async def reset_site_session(run_cli, site):
    """只释放该平台的 adapter 会话；下一次 persistent 命令自动创建新标签页。"""
    # browser close 只关闭 browser surface；adapter 必须按 surface + session 精确释放。
    # OpenCLI src/execution.ts / src/browser/daemon-client.ts 的本地协议。
    output = await run_cli("browser", "session", "list", "--surface", "adapter", "-f", "json")
    try:
        payload = json.loads(output)
    except (TypeError, ValueError):
        raise OpenCliCommandUnavailable("无法读取站点会话，未重建标签页") from None
    data = payload.get("data") if isinstance(payload, dict) else None
    if (not isinstance(payload, dict) or payload.get("ok") is not True
            or not isinstance(data, dict) or not isinstance(data.get("sessions"), list)):
        raise OpenCliCommandUnavailable("无法读取站点会话，未重建标签页")
    sessions = [row for row in data["sessions"] if isinstance(row, dict)
                and row.get("surface") == "adapter" and row.get("session") == f"site:{site}"]
    if not sessions:
        return
    contexts = {row.get("contextId") for row in sessions}
    if len(contexts) != 1:
        raise OpenCliCommandUnavailable("站点会话属于多个浏览器配置，请先选择 OpenCLI profile")
    command = {"id": uuid4().hex, "action": "close-window", "surface": "adapter", "session": f"site:{site}"}
    if context := next(iter(contexts)):
        command["contextId"] = context
    async with httpx.AsyncClient(trust_env=False, timeout=5) as client:
        response = await client.post("http://127.0.0.1:19825/command", headers={"X-OpenCLI": "1"}, json=command)
        try:
            response.raise_for_status()
            result = response.json()
        except (httpx.HTTPStatusError, ValueError):
            raise OpenCliCommandUnavailable("站点会话重建请求失败") from None
    if not isinstance(result, dict) or result.get("ok") is not True:
        if isinstance(result, dict) and error_scope(OpenCliError(str(result.get("error", "")))) == "bridge":
            raise OpenCliError("BROWSER_CONNECT: 重建会话时连接中断")
        raise OpenCliCommandUnavailable("站点会话重建失败")


class OpenCLISessions:
    """一个设备连接共用一组站点锁；停用状态按 run_id 和来源能力隔离。"""

    def __init__(self, *, run_cli, probe_bridge, refresh_platform):
        self.run_cli = run_cli
        self.probe_bridge = probe_bridge
        self.refresh_platform = refresh_platform
        self.locks = {}
        self.disabled = set()

    async def execute(self, capability, run_id, operation, *, session_site=None):
        site = session_site or capability.split()[0]
        source_key = (str(run_id), capability)
        async with self.locks.setdefault(site, asyncio.Lock()):
            if source_key in self.disabled:
                raise OpenCliConnectionUnavailable("本次任务已停止使用此来源")
            waits = 0
            rebuilt = False
            attempts = 0
            while True:
                try:
                    attempts += 1
                    return await operation()
                except (OpenCliError, TimeoutError, httpx.TransportError) as exc:
                    scope = error_scope(exc)
                    if scope == "platform":
                        await self.refresh_platform(capability, exc)
                        raise
                    if scope == "tab" and not rebuilt and attempts < 3:
                        rebuilt = True
                        try:
                            await reset_site_session(self.run_cli, site)
                        except (OpenCliError, httpx.TransportError, TimeoutError) as reset_error:
                            if error_scope(reset_error) != "bridge":
                                raise
                            scope = "bridge"
                        else:
                            continue
                    if scope == "tab":
                        raise OpenCliCommandUnavailable("重建站点会话后仍无法读取此来源") from None
                    recovered = False
                    while waits < 2:
                        waits += 1
                        await asyncio.sleep(10)
                        if await self.probe_bridge() == "connected":
                            recovered = True
                            break
                    if recovered and attempts < 3:
                        continue
                    self.disabled.add(source_key)
                    raise OpenCliConnectionUnavailable("连接等待两次（每次 10 秒）后仍未恢复，本次任务停止使用此来源") from None
