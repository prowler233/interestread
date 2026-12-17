"""进程级日志持久化、轮转与脱敏格式化，不承担业务数据或追踪存储。"""
from datetime import datetime, timezone
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import sys

from src.tracing import exception_details, redact

ROOT = Path(__file__).resolve().parents[1]
_configured = set()


class StructuredFormatter(logging.Formatter):
    """日志文件保留统一字段及仅文件可见的 span_id。"""

    def __init__(self, component):
        super().__init__()
        self.component = component

    def format(self, record):
        message = record.getMessage()
        if message.startswith("{"):
            try:
                json.loads(message)
                return redact(message)
            except (TypeError, ValueError):
                pass
        data = {
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "component": self.component,
            "event": redact(message),
        }
        if record.exc_info:
            error = record.exc_info[1]
            if error is not None:
                if getattr(error, "__traceback__", None) is None and record.exc_info[2] is not None:
                    error = error.with_traceback(record.exc_info[2])
                for key, value in exception_details(error).items():
                    if value is not None and value != "":
                        data[key] = redact(value)
        return json.dumps(data, ensure_ascii=False, default=str)


class ConsoleFormatter(logging.Formatter):
    """终端输出与文件相同的简略字段，但不输出仅日志文件保留的 span_id。"""

    def format(self, record):
        message = record.getMessage()
        if message.startswith("{"):
            try:
                data = json.loads(message)
                data.pop("span_id", None)
                return redact(json.dumps(data, ensure_ascii=False, default=str))
            except (TypeError, ValueError):
                pass
        return redact(message)


def _env_int(name, default):
    try:
        value = int(os.environ.get(name, default))
        return value if value > 0 else default
    except (TypeError, ValueError):
        return default


def _attach(logger, handler, path):
    for existing in logger.handlers:
        if getattr(existing, "_interestread_log", None) == path:
            return
    handler._interestread_log = path
    logger.addHandler(handler)


def configure_logging(component="app", *, level=logging.INFO, stream=False):
    """幂等配置：JSON 文件日志按大小轮转，控制台可选。"""
    root = logging.getLogger()
    if level is not None:
        root.setLevel(min(root.level, level) if root.level else level)
    directory = Path(os.environ.get("INTERESTREAD_LOG_DIR", str(ROOT / ".state" / "logs")))
    try:
        directory.mkdir(parents=True, exist_ok=True)
        path = str(directory / f"{component}.log")
        handler = RotatingFileHandler(
            path, maxBytes=_env_int("INTERESTREAD_LOG_MAX_BYTES", 10_000_000),
            backupCount=_env_int("INTERESTREAD_LOG_BACKUP_COUNT", 5), encoding="utf-8")
        handler.setFormatter(StructuredFormatter(component))
        handler.setLevel(level or logging.INFO)
        _attach(root, handler, path)
        # uvicorn 使用自己的 handler 且不向 root 传播，显式挂接以保留 API 日志。
        for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "celery"):
            named = logging.getLogger(name)
            if not named.propagate:
                _attach(named, handler, path)
    except OSError:
        pass
    if stream and not any(getattr(h, "_interestread_console", False) for h in root.handlers):
        console = logging.StreamHandler(sys.stderr)
        console._interestread_console = True
        console.setFormatter(ConsoleFormatter())
        root.addHandler(console)
    _configured.add((os.getpid(), component))
