"""任务级追踪。只发送受控元数据，不采集异常消息、堆栈、请求或结果。"""
import hashlib
import json
import logging
import os
import re
import threading
import time
import traceback
from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache
from pathlib import Path
from uuid import UUID

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.id_generator import RandomIdGenerator
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor, SpanExporter, SpanExportResult,
)
from opentelemetry.sdk.resources import Resource
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import AnyHttpUrl
from pydantic_settings import BaseSettings, SettingsConfigDict


class TraceSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=Path(__file__).resolve().parents[1] / ".env",
                                      env_prefix="TRACING_", extra="ignore", hide_input_in_errors=True)
    enabled: bool = False
    endpoint: AnyHttpUrl = "http://127.0.0.1:4318/v1/traces"
    trust_env: bool = False


def _ids(run_id):
    # 任务主键全局唯一，旧任务和恢复任务无需修改数据库或业务快照。
    digest = hashlib.sha256(b"interestread/run/v1/" + UUID(str(run_id)).bytes).digest()
    return int.from_bytes(digest[:16]) or 1, int.from_bytes(digest[16:24]) or 1


def trace_id(run_id):
    return trace.format_trace_id(_ids(run_id)[0])


_SENSITIVE_KEY = re.compile(
    r"(?i)(?:^|[_-])(api[_-]?key|apikey|token|secret|password|passwd|pwd|cookie|"
    r"authorization|session|credential|access[_-]?key)")
_BEARER = re.compile(r"(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._~+/=-]+")
_COOKIE_HEADER = re.compile(r"(?i)(\b(?:set-)?cookie\s*[:=]\s*)[^\r\n]+")
_QUERY_SECRET = re.compile(
    r"(?i)([?&](?:token|access_token|api_key|apikey|key|secret|password|passwd|pwd|"
    r"cookie|session|session_id|authorization)=)[^&#\s]+")
_ASSIGN_SECRET = re.compile(
    r"(?i)(\b(?:api[_-]?key|token|access_token|secret|password|passwd|pwd|cookie|"
    r"authorization|session[_-]?id)\b\s*[:=]\s*)[^\s,;&\"']+")


def redact(value):
    """脱敏文本中的凭据、Cookie、密码和敏感查询参数。"""
    text = str(value)
    text = _BEARER.sub(lambda m: m.group(0).split(None, 1)[0] + " [REDACTED]", text)
    text = _COOKIE_HEADER.sub(r"\1[REDACTED]", text)
    text = _QUERY_SECRET.sub(r"\1[REDACTED]", text)
    text = _ASSIGN_SECRET.sub(r"\1[REDACTED]", text)
    return text


def redact_fields(value, key=None):
    """递归脱敏结构化字段，保留业务 ID 与非敏感上下文。"""
    if key is not None and _SENSITIVE_KEY.search(str(key)):
        return "[REDACTED]"
    if isinstance(value, str):
        return redact(value)
    if isinstance(value, dict):
        return {k: redact_fields(v, k) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact_fields(item) for item in value]
    return value


def exception_details(exc):
    """提取异常类型、脱敏详情与完整调用栈及最深业务位置。"""
    stack = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    frames = traceback.extract_tb(exc.__traceback__)
    frame = frames[-1] if frames else None
    return {
        "exception_type": type(exc).__name__,
        "exception_detail": redact(str(exc))[:4000],
        "file": frame.filename if frame else None,
        "function": frame.name if frame else None,
        "line": frame.lineno if frame else None,
        "stack": redact(stack),
    }


_root = ContextVar("interestread_root", default=None)
_run = ContextVar("interestread_run", default=None)
_propagator = TraceContextTextMapPropagator()


def current_span_id(run_id=None):
    """仅关联当前任务的有效 span，不把其他任务的上下文带入错误记录。"""
    ctx = trace.get_current_span().get_span_context()
    if ctx.is_valid and ctx.trace_flags.sampled and (run_id is None or ctx.trace_id == _ids(run_id)[0]):
        return trace.format_span_id(ctx.span_id)
    return None


class RoutineLogFilter(logging.Filter):
    """请求访问及客户端成功请求只在调试时显示，保留异常状态码。"""
    def filter(self, record):
        if record.levelno != logging.INFO:
            return True
        if record.name == "uvicorn.access" and isinstance(record.args, tuple) and len(record.args) >= 5:
            if int(record.args[4]) >= 400:
                return True
        record.levelno, record.levelname = logging.DEBUG, "DEBUG"
        return logging.getLogger(record.name).isEnabledFor(logging.DEBUG)


for _name in ("uvicorn.access", "httpx", "celery.worker.strategy", "celery.app.trace"):
    logging.getLogger(_name).addFilter(RoutineLogFilter())


_log_lock = threading.Lock()
_repeats = {}


def flush_repeats():
    """每个进程共用一个时间窗口，持续故障与已恢复故障均输出汇总。"""
    with _log_lock:
        entries = list(_repeats.items())
        _repeats.clear()
    for (logger, level, event, run_id, stage, error_type, status), count in entries:
        if count:
            logger.log(level, json.dumps(dict(event=event, repeated=count, run_id=run_id,
                trace_id=trace_id(run_id) if run_id else None, stage=stage,
                error_type=error_type, http_status=status), ensure_ascii=False,
                default=str))


def log_event(logger, level, event, *, run_id=None, **fields):
    """日志仅由调用方显式提供安全字段，禁用导出时仍保留任务标识。"""
    if not logger.isEnabledFor(level):
        return
    run_id = run_id or _run.get()
    fields = redact_fields(dict(fields))
    if level >= logging.WARNING and not logger.isEnabledFor(logging.DEBUG):
        key = (logger, level, event, str(run_id) if run_id else None, fields.get("stage"),
               fields.get("error_type"), fields.get("http_status"))
        with _log_lock:
            if key in _repeats:
                _repeats[key] += 1
                return
            if not _repeats:
                timer = threading.Timer(30, flush_repeats)
                timer.daemon = True
                timer.start()
            _repeats[key] = 0
    if run_id is not None:
        fields.update(run_id=str(run_id), trace_id=trace_id(run_id))
        fields.setdefault("span_id", current_span_id(run_id))
    else:
        ctx = trace.get_current_span().get_span_context()
        if ctx.is_valid and ctx.trace_flags.sampled:
            fields.setdefault("trace_id", trace.format_trace_id(ctx.trace_id))
            fields.setdefault("span_id", trace.format_span_id(ctx.span_id))
    logger.log(level, json.dumps({"event": event, **fields}, ensure_ascii=False, default=str))


def log_exception(logger, event, exc, *, run_id=None, level=logging.ERROR, **fields):
    """在异常边界记录一次完整结构化异常；上层只保留业务失败摘要。"""
    details = exception_details(exc)
    fields.setdefault("request_target", None)
    fields.setdefault("duration_ms", None)
    fields.setdefault("retry_count", 0)
    fields.setdefault("context", {})
    fields.setdefault("error_type", details["exception_type"])
    fields.update(details)
    log_event(logger, level, event, run_id=run_id, **fields)


def _exception_chain(exc):
    seen = set()
    pending = [exc]
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        yield current
        pending.extend((getattr(current, "__cause__", None),
                        getattr(current, "__context__", None)))


def exception_logged(exc):
    return any(getattr(item, "_interestread_logged", False) for item in _exception_chain(exc))


def log_exception_once(logger, event, exc, *, run_id=None, level=logging.ERROR, **fields):
    """同一异常链只在最深边界完整记录一次；已记录时由上层仅写业务摘要。"""
    if exception_logged(exc):
        return False
    log_exception(logger, event, exc, run_id=run_id, level=level, **fields)
    for item in _exception_chain(exc):
        try:
            item._interestread_logged = True
        except Exception:
            pass
    return True


def traceparent_for(run_id):
    """生成与任务 Trace 一致、供本地采集进程继承的 W3C traceparent。"""
    tid, root_sid = _ids(run_id)
    ctx = trace.get_current_span().get_span_context()
    parent = ctx.span_id if (ctx.is_valid and ctx.trace_id == tid and ctx.trace_flags.sampled) else root_sid
    return f"00-{tid:032x}-{parent:016x}-01"


def current_traceparent():
    """导出当前有效 Span 的 W3C traceparent；未启用追踪时返回 None。"""
    ctx = trace.get_current_span().get_span_context()
    if ctx.is_valid and ctx.trace_flags.sampled:
        return f"00-{ctx.trace_id:032x}-{ctx.span_id:016x}-01"
    return trace_headers().get("traceparent")


class RunIds(RandomIdGenerator):
    def generate_trace_id(self):
        return _root.get()[0] if _root.get() else super().generate_trace_id()

    def generate_span_id(self):
        return _root.get()[1] if _root.get() else super().generate_span_id()


class _CircuitBreakerExporter(SpanExporter):
    """Trace 不可用时快速失败并熔断，不阻塞业务也不刷屏上报错误。"""

    def __init__(self, inner, cooldown_seconds=30):
        self._inner = inner
        self._cooldown = cooldown_seconds
        self._retry_at = 0.0
        self._lock = threading.Lock()

    def export(self, spans):
        stamp = time.monotonic()
        with self._lock:
            if stamp < self._retry_at:
                return SpanExportResult.FAILURE
        try:
            result = self._inner.export(spans)
        except Exception:
            result = SpanExportResult.FAILURE
        if result == SpanExportResult.SUCCESS:
            with self._lock:
                self._retry_at = 0.0
            return result
        with self._lock:
            self._retry_at = stamp + self._cooldown
        log_event(logging.getLogger(__name__), logging.WARNING, "trace_export_unavailable",
                  component="tracing", retry_after_seconds=int(self._cooldown))
        return SpanExportResult.FAILURE

    def force_flush(self, timeout_millis=30000):
        if time.monotonic() < self._retry_at:
            return False
        try:
            return self._inner.force_flush(timeout_millis)
        except Exception:
            return False

    def shutdown(self):
        try:
            self._inner.shutdown()
        except Exception:
            pass


@lru_cache(maxsize=1)
def _provider(pid):
    # Celery 在 fork 后才初始化本进程的批量导出线程。
    try:
        settings = TraceSettings()
        if not settings.enabled:
            return None
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        # 本地 Collector 不应被 HTTP(S)_PROXY 截走；显式关闭环境代理，避免 OTLP 上报超时。
        session = None
        try:
            import requests
            session = requests.Session()
            session.trust_env = settings.trust_env
        except Exception:
            session = None
        logging.getLogger("opentelemetry.exporter.otlp").setLevel(logging.CRITICAL)
        exporter = _CircuitBreakerExporter(OTLPSpanExporter(
            endpoint=str(settings.endpoint), timeout=1.5, session=session))
        provider = TracerProvider(resource=Resource({"service.name": "interestread"}), id_generator=RunIds())
        provider.add_span_processor(BatchSpanProcessor(
            exporter, schedule_delay_millis=1000, max_queue_size=2048,
            max_export_batch_size=256))
        return provider
    except Exception as exc:
        logging.getLogger(__name__).warning("追踪初始化失败 %s", type(exc).__name__)
        return None


def trace_headers():
    headers = {}
    if _provider(os.getpid()):
        _propagator.inject(headers)
    return headers


def _parent(run_id, headers):
    tid, sid = _ids(run_id)
    if isinstance(headers, dict) and isinstance(headers.get("traceparent"), str):
        ctx = _propagator.extract({"traceparent": headers.get("traceparent", "")})
        remote = trace.get_current_span(ctx).get_span_context()
        if remote.is_valid and remote.trace_id == tid and remote.trace_flags.sampled:
            return ctx
    parent = trace.SpanContext(tid, sid, True, trace.TraceFlags(trace.TraceFlags.SAMPLED))
    return trace.set_span_in_context(trace.NonRecordingSpan(parent), Context())


@contextmanager
def span(name, *, run_id=None, root=False, headers=None, kind=trace.SpanKind.INTERNAL,
         start_time=None):
    """通过 Outbox 的任务身份恢复父上下文，进程内自动继承当前 span。"""
    current = trace.INVALID_SPAN
    try:
        provider = _provider(os.getpid())
        if provider and (run_id is not None or trace.get_current_span().is_recording()):
            ctx = None
            if run_id is not None:
                ctx = Context() if root else _parent(run_id, headers)
            token = _root.set(_ids(run_id) if root else None)
            try:
                current = provider.get_tracer("interestread").start_span(
                    name, context=ctx, kind=kind, start_time=start_time)
            finally:
                _root.reset(token)
    except Exception as exc:
        logging.getLogger(__name__).warning("追踪启动失败 %s", type(exc).__name__)
    run_token = _run.set(run_id or _run.get())
    try:
        if current is trace.INVALID_SPAN:
            yield current
            return
        with trace.use_span(current, end_on_exit=True, record_exception=False, set_status_on_exception=False):
            try:
                yield current
            except BaseException as exc:
                current.set_attribute("error.type", type(exc).__name__)
                current.set_status(trace.StatusCode.ERROR, type(exc).__name__)
                try:
                    current.add_event("exception", {
                        "exception.type": type(exc).__name__,
                    })
                except Exception:
                    pass
                raise
            finally:
                try:
                    if current.is_recording() and getattr(current, "start_time", None):
                        current.set_attribute(
                            "duration_ms", round(max(0.0, (time.time_ns() - current.start_time) / 1_000_000), 3))
                except Exception:
                    pass
    finally:
        _run.reset(run_token)
