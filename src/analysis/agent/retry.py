"""统一重试分类与退避；认证、参数及业务错误不按网络故障反复执行。"""
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import random
import math
from typing import Literal

import httpx
from pydantic import Field
from sqlalchemy.exc import OperationalError

from src.analysis.agent.models import StrictModel


class RetryDecision(StrictModel):
    kind: Literal["transient", "permanent", "context_overflow"]
    delay_hint: float = Field(default=0, ge=0)
    status_code: int | None = None


def classify_error(error):
    if isinstance(error, httpx.HTTPStatusError):
        response = error.response
        # 只提取机器错误代码，不将可能含密钥或正文的原始服务端消息写入日志。
        try:
            body = response.json()
            code = body.get("error", {}).get("code", "") if isinstance(body.get("error"), dict) else body.get("code", "")
        except (ValueError, AttributeError, TypeError, httpx.ResponseNotRead):
            code = ""
        if response.status_code in (400, 413) and code in (
                "context_length_exceeded", "context_window_exceeded", "input_too_long"):
            return RetryDecision(kind="context_overflow", status_code=response.status_code)
        delay = 0
        hint = response.headers.get("Retry-After", "")
        try:
            delay = max(0, float(hint))
        except ValueError:
            try:
                delay = max(0, (parsedate_to_datetime(hint) - datetime.now(timezone.utc)).total_seconds())
            except (ValueError, TypeError, OverflowError):
                pass
        if not math.isfinite(delay):
            delay = 0
        return RetryDecision(kind="transient" if response.status_code == 429 or response.status_code >= 500
            else "permanent", delay_hint=delay, status_code=response.status_code)
    if isinstance(error, (TimeoutError, httpx.TransportError, ConnectionError)):
        return RetryDecision(kind="transient")
    if isinstance(error, OperationalError):
        code = getattr(error.orig, "sqlstate", "") or ""
        return RetryDecision(kind="transient" if code.startswith("08") or code in ("40001", "40P01", "57P01")
            else "permanent")
    # 工具可能通过操作系统接口连接服务，文件不存在与权限错误不属于临时故障。
    if isinstance(error, OSError) and not isinstance(error, (FileNotFoundError, PermissionError)):
        return RetryDecision(kind="transient")
    return RetryDecision(kind="permanent")


def retry_delay(attempt, settings, hint=0):
    """指数退避加抖动，服务端等待提示不得被缩短；总时限在等待前检查。"""
    cap = settings.get("retry_max_seconds", 30)
    base = min(cap, settings.get("retry_initial_seconds", 1) * 2 ** min(max(attempt - 1, 0), 12))
    return max(hint, random.uniform(base / 2, base))
