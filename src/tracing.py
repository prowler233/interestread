"""任务级追踪。只发送受控元数据，不采集异常消息、堆栈、请求或结果。"""
import hashlib
import json
import logging
import os
import threading
from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache
from pathlib import Path
from uuid import UUID

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.id_generator import RandomIdGenerator
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.resources import Resource
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import AnyHttpUrl
from pydantic_settings import BaseSettings, SettingsConfigDict


class TraceSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=Path(__file__).resolve().parents[1] / ".env",
                                      env_prefix="TRACING_", extra="ignore", hide_input_in_errors=True)
    enabled: bool = False
    endpoint: AnyHttpUrl = "http://127.0.0.1:4318/v1/traces"


def _ids(run_id):
    # 任务主键全局唯一，旧任务和恢复任务无需修改数据库或业务快照。
    digest = hashlib.sha256(b"interestread/run/v1/" + UUID(str(run_id)).bytes).digest()
    return int.from_bytes(digest[:16]) or 1, int.from_bytes(digest[16:24]) or 1


def trace_id(run_id):
    return trace.format_trace_id(_ids(run_id)[0])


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
                error_type=error_type, http_status=status), ensure_ascii=False))


def log_event(logger, level, event, *, run_id=None, **fields):
    """日志仅由调用方显式提供安全字段，禁用导出时仍保留任务标识。"""
    if not logger.isEnabledFor(level):
        return
    run_id = run_id or _run.get()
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
    logger.log(level, json.dumps({"event": event, **fields}, ensure_ascii=False))


class RunIds(RandomIdGenerator):
    def generate_trace_id(self):
        return _root.get()[0] if _root.get() else super().generate_trace_id()

    def generate_span_id(self):
        return _root.get()[1] if _root.get() else super().generate_span_id()


@lru_cache(maxsize=1)
def _provider(pid):
    # Celery 在 fork 后才初始化本进程的批量导出线程。
    try:
        settings = TraceSettings()
        if not settings.enabled:
            return None
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        exporter = OTLPSpanExporter(endpoint=str(settings.endpoint), timeout=2)
        provider = TracerProvider(resource=Resource({"service.name": "interestread"}), id_generator=RunIds())
        provider.add_span_processor(BatchSpanProcessor(exporter, schedule_delay_millis=500))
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
                current.set_status(trace.StatusCode.ERROR)
                raise
    finally:
        _run.reset(run_token)
