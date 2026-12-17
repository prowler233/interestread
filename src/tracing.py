"""任务级追踪与统一结构化日志。

日志只输出简略错误字段；Trace 在最相关 Span 记录脱敏后的完整异常诊断。
Trace 不可用时由持久化日志补充异常类型、消息与调用栈兜底。
"""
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
from datetime import datetime, timezone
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
    r"cookie|session|session_id|authorization|signature)=)[^&#\s]+")
_ASSIGN_SECRET = re.compile(
    r"(?i)(\b(?:api[_-]?key|token|access_token|secret|password|passwd|pwd|cookie|"
    r"authorization|session[_-]?id|content|body|article|text)\b\s*[:=]\s*)[^\s,;&\"']+")


def redact(value):
    """脱敏文本中的凭据、Cookie、密码、敏感查询参数和用户正文载荷。"""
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


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _error_frame(tb):
    """优先返回异常调用栈中最深的项目业务代码帧，没有时退回最深帧。"""
    frames = traceback.extract_tb(tb) if tb is not None else []
    if not frames:
        return None
    for frame in reversed(frames):
        try:
            Path(frame.filename).resolve().relative_to(PROJECT_ROOT)
            return frame
        except (OSError, ValueError):
            continue
    return frames[-1]


def exception_details(exc):
    """提取脱敏异常类型、消息、完整调用栈及业务代码定位。"""
    frame = _error_frame(getattr(exc, "__traceback__", None))
    file_path = None
    function = None
    line = None
    if frame is not None:
        try:
            file_path = str(Path(frame.filename).resolve())
        except OSError:
            file_path = frame.filename
        function = frame.name
        line = frame.lineno
    stack = redact("".join(traceback.format_exception(
        type(exc), exc, getattr(exc, "__traceback__", None))))
    return {
        "exception.type": type(exc).__name__,
        "exception.message": redact(str(exc)),
        "exception.stacktrace": stack,
        "code.file.path": file_path,
        "code.function.name": function,
        "code.line.number": line,
    }


_root = ContextVar("interestread_root", default=None)
_run = ContextVar("interestread_run", default=None)
_propagator = TraceContextTextMapPropagator()
_trace_export_down = False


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


_COMPONENT_MAP = {
    "src.main": "api", "src.api": "api", "uvicorn": "api", "uvicorn.error": "api",
    "uvicorn.access": "api", "src.worker": "worker", "src.local_worker": "local_worker",
    "src.news.collect": "collector", "src.news.content_cache": "collector", "src.news.parse": "collector",
    "src.service.workflow.pipeline": "workflow", "src.service.analysis_service": "analysis",
    "src.service.device_service": "device", "src.db.batch_writer": "store",
    "src.db.failures": "errors", "src.tracing": "tracing", "src.agent.loop": "agent",
}


def _component_for(logger, explicit=None):
    if explicit:
        return redact(str(explicit))
    name = getattr(logger, "name", "app")
    if name in _COMPONENT_MAP:
        return _COMPONENT_MAP[name]
    for prefix, component in _COMPONENT_MAP.items():
        if name.startswith(prefix + "."):
            return component
    if name.startswith("celery"):
        return "worker"
    if name.startswith("httpx"):
        return "http"
    return redact(name or "app")


def _present(value):
    return value is not None and value != "" and value != {} and value != []


def _timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


_LOG_FIELDS = ("timestamp", "level", "component", "event", "run_id", "trace_id", "span_id",
               "stage", "source_id", "error_type", "attempts", "repeated")
_FALLBACK_FIELDS = ("exception.type", "exception.message", "exception.stacktrace",
                    "code.file.path", "code.function.name", "code.line.number")


def _build_payload(logger, level, event, *, run_id=None, fields=None, component=None,
                   fallback=None):
    raw = dict(fields or {})
    explicit_component = component or raw.pop("component", None)
    payload = {
        "timestamp": _timestamp(),
        "level": logging.getLevelName(level) if isinstance(level, int) else str(level).upper(),
        "component": _component_for(logger, explicit_component),
        "event": event,
    }
    run_id = run_id or _run.get()
    ctx = trace.get_current_span().get_span_context()
    if run_id is not None:
        try:
            payload["run_id"] = str(run_id)
            payload["trace_id"] = trace_id(run_id)
            span_id = current_span_id(run_id)
            if span_id:
                payload["span_id"] = span_id
        except (ValueError, TypeError):
            pass
    elif ctx.is_valid and ctx.trace_flags.sampled:
        payload["trace_id"] = trace.format_trace_id(ctx.trace_id)
        payload["span_id"] = trace.format_span_id(ctx.span_id)
    for key in ("stage", "source_id", "error_type"):
        value = raw.get(key)
        if _present(value):
            payload[key] = redact_fields(value, key)
    attempts = raw.get("attempts")
    try:
        attempts = int(attempts) if attempts is not None else None
    except (TypeError, ValueError):
        attempts = None
    if attempts is not None and attempts > 1:
        payload["attempts"] = attempts
    if raw.get("repeated") is not None:
        payload["repeated"] = raw["repeated"]
    if fallback:
        for key in _FALLBACK_FIELDS:
            value = fallback.get(key)
            if _present(value):
                payload[key] = redact_fields(value, key)
    return payload


_log_lock = threading.Lock()
_repeats = {}


def flush_repeats():
    """每个进程共用一个时间窗口，持续故障与已恢复故障均输出汇总。"""
    with _log_lock:
        entries = list(_repeats.items())
        _repeats.clear()
    for (logger, level, event, run_id, stage, source_id, error_type), count in entries:
        if count:
            payload = _build_payload(logger, level, event, run_id=run_id,
                                     fields={"stage": stage, "source_id": source_id,
                                             "error_type": error_type, "repeated": count})
            logger.log(level, json.dumps(payload, ensure_ascii=False, default=str))


def log_event(logger, level, event, *, run_id=None, **fields):
    """统一简略日志字段；同一失败按 logger/任务/阶段/来源/类型限频聚合。"""
    if not logger.isEnabledFor(level):
        return
    run_id = run_id or _run.get()
    fields = redact_fields(dict(fields))
    if level >= logging.WARNING and not logger.isEnabledFor(logging.DEBUG):
        key = (logger, level, event, str(run_id) if run_id else None, fields.get("stage"),
               fields.get("source_id"), fields.get("error_type"))
        with _log_lock:
            if key in _repeats:
                _repeats[key] += 1
                return
            if not _repeats:
                timer = threading.Timer(30, flush_repeats)
                timer.daemon = True
                timer.start()
            _repeats[key] = 0
    payload = _build_payload(logger, level, event, run_id=run_id, fields=fields)
    logger.log(level, json.dumps(payload, ensure_ascii=False, default=str))


def _apply_error_context(target, *, stage=None, source_id=None, request_target=None,
                         http_status=None, attempts=None):
    for key, value in (("stage", stage), ("source_id", source_id)):
        if _present(value):
            target.set_attribute(key, redact(str(value)))
    if _present(request_target):
        target.set_attribute("request_target", redact(str(request_target))[:1000])
    if http_status is not None:
        try:
            target.set_attribute("http.response.status_code", int(http_status))
        except (TypeError, ValueError):
            pass
    if attempts is not None:
        try:
            target.set_attribute("attempts", int(attempts))
        except (TypeError, ValueError):
            pass


def record_span_exception(exc, *, stage=None, source_id=None, request_target=None,
                          http_status=None, attempts=None, span_obj=None):
    """在最相关 Span 完整记录一次异常；已记录时上层只标记失败。"""
    current = span_obj if span_obj is not None else trace.get_current_span()
    try:
        ctx = current.get_span_context()
        if not (ctx.is_valid and getattr(ctx, "trace_flags", None) and ctx.trace_flags.sampled):
            return False
        if not current.is_recording():
            return False
        if getattr(exc, "_interestread_span_recorded", False):
            current.set_attribute("error.type", type(exc).__name__)
            current.set_status(trace.StatusCode.ERROR, type(exc).__name__)
            original = getattr(exc, "_interestread_error_span", None)
            if original is not None and original.is_recording():
                _apply_error_context(
                    original, stage=stage, source_id=source_id, request_target=request_target,
                    http_status=http_status, attempts=attempts)
            return False
        details = {key: value for key, value in exception_details(exc).items()
                   if _present(value)}
        current.set_attribute("error.type", type(exc).__name__)
        current.set_status(trace.StatusCode.ERROR, type(exc).__name__)
        _apply_error_context(
            current, stage=stage, source_id=source_id, request_target=request_target,
            http_status=http_status, attempts=attempts)
        for key, value in details.items():
            current.set_attribute(key, value)
        current.add_event("exception", details)
        try:
            exc._interestread_span_recorded = True
            exc._interestread_error_span = current
        except Exception:
            pass
        return True
    except Exception:
        return False


def annotate_span(*, stage=None, source_id=None, request_target=None, http_status=None,
                  attempts=None, error_type=None, failed=False):
    """向当前 Span 补充失败上下文；不重复记录异常栈。"""
    current = trace.get_current_span()
    try:
        ctx = current.get_span_context()
        if not (ctx.is_valid and ctx.trace_flags.sampled and current.is_recording()):
            return
        for key, value in (("stage", stage), ("source_id", source_id)):
            if _present(value):
                current.set_attribute(key, redact(str(value)))
        if _present(request_target):
            current.set_attribute("request_target", redact(str(request_target))[:1000])
        if http_status is not None:
            try:
                current.set_attribute("http.response.status_code", int(http_status))
            except (TypeError, ValueError):
                pass
        if attempts is not None:
            try:
                current.set_attribute("attempts", int(attempts))
            except (TypeError, ValueError):
                pass
        if failed:
            if error_type:
                current.set_attribute("error.type", redact(str(error_type)))
            current.set_status(trace.StatusCode.ERROR, error_type or "Failed")
    except Exception:
        pass


def log_exception(logger, event, exc, *, run_id=None, level=logging.ERROR, **fields):
    """仅向日志写简略错误字段；异常详情进入最相关 Span，Trace 不可用时日志兜底。"""
    stage = fields.get("stage")
    source_id = fields.get("source_id")
    attempts = fields.get("attempts")
    request_target = fields.get("request_target")
    http_status = fields.get("http_status", fields.get("http.response.status_code"))
    already_recorded = bool(getattr(exc, "_interestread_span_recorded", False))
    recorded = record_span_exception(
        exc, stage=stage, source_id=source_id, request_target=request_target,
        http_status=http_status, attempts=attempts)
    base = {"stage": stage, "source_id": source_id, "attempts": attempts,
            "error_type": type(exc).__name__}
    fallback = None
    if not (recorded or already_recorded) or _trace_export_down:
        fallback = exception_details(exc)
    payload_fields = fields | base
    if fallback:
        # log_event 过滤普通字段；兜底异常字段通过专门合并传入。
        if not logger.isEnabledFor(level):
            return
        fields_redacted = redact_fields(dict(payload_fields))
        run_id = run_id or _run.get()
        if level >= logging.WARNING and not logger.isEnabledFor(logging.DEBUG):
            key = (logger, level, event, str(run_id) if run_id else None, base.get("stage"),
                   base.get("source_id"), base.get("error_type"))
            with _log_lock:
                if key in _repeats:
                    _repeats[key] += 1
                    return
                if not _repeats:
                    timer = threading.Timer(30, flush_repeats)
                    timer.daemon = True
                    timer.start()
                _repeats[key] = 0
        payload = _build_payload(logger, level, event, run_id=run_id,
                                 fields=fields_redacted, fallback=fallback)
        logger.log(level, json.dumps(payload, ensure_ascii=False, default=str))
        return
    log_event(logger, level, event, run_id=run_id, **payload_fields)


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
    """同一异常链只在最深边界记录一次；已记录时由上层仅写业务失败摘要。"""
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
        global _trace_export_down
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
            _trace_export_down = False
            return result
        with self._lock:
            self._retry_at = stamp + self._cooldown
        _trace_export_down = True
        log_event(logging.getLogger(__name__), logging.WARNING, "trace_export_unavailable",
                  component="tracing")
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
                recorded = record_span_exception(exc, span_obj=current)
                if not recorded:
                    try:
                        current.set_attribute("error.type", type(exc).__name__)
                        current.set_status(trace.StatusCode.ERROR, type(exc).__name__)
                    except Exception:
                        pass
                raise
    finally:
        _run.reset(run_token)
