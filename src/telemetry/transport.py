"""OTLP 投递与本地待投递队列；诊断详情不进入 SQL、Redis 或运行日志。"""
from datetime import datetime
import base64
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
import threading
import time
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import httpx
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

_role = "app"
_device = False


class TraceUnavailable(RuntimeError):
    pass


class TraceRejected(TraceUnavailable):
    pass


def set_role(role):
    global _role, _device
    _device = str(role).startswith("device:")
    _role = sha256(str(role).encode()).hexdigest()[:20]


def settings():
    from src.telemetry.tracing import TraceSettings
    return TraceSettings()


def canonical(payload):
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def batch_id(payload):
    return uuid5(NAMESPACE_URL, sha256(canonical(payload)).hexdigest())


class TraceQueue:
    def __init__(self, directory=None):
        self.path = Path(directory) if directory is not None else settings().spool_dir / _role

    def put(self, payload):
        uid = batch_id(payload)
        self.path.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd, temporary = tempfile.mkstemp(prefix=".trace-", dir=self.path)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(canonical(payload))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path / f"{uid}.json")
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
        return uid

    def pending(self, limit=4):
        if not self.path.exists():
            return []
        rows = []
        for path in sorted(self.path.glob("*.json"), key=lambda item: item.stat().st_mtime_ns)[:limit]:
            payload = json.loads(path.read_bytes())
            uid = UUID(path.stem)
            if batch_id(payload) != uid:
                raise ValueError("Trace 待投递文件校验失败，原文件保留")
            rows.append({"id": str(uid), "payload": payload})
        return rows

    def quarantine(self, ids):
        rejected = self.path / "rejected"
        rejected.mkdir(mode=0o700, parents=True, exist_ok=True)
        for uid in ids:
            filename = str(UUID(str(uid))) + '.json'
            source = self.path / filename
            if source.exists():
                os.replace(source, rejected / filename)

    def acknowledge(self, ids):
        for value in ids:
            (self.path / f"{UUID(str(value))}.json").unlink(missing_ok=True)


def attributes(values):
    from src.telemetry.tracing import redact_fields
    result = []
    for key, value in redact_fields(values).items():
        if value is None:
            continue
        if isinstance(value, bool):
            encoded = {"boolValue": value}
        elif isinstance(value, int):
            encoded = {"intValue": str(value)}
        elif isinstance(value, float):
            encoded = {"doubleValue": value}
        else:
            encoded = {"stringValue": value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)}
        result.append({"key": key, "value": encoded})
    return result


def diagnostic_payload(tid, details, *, name="diagnostic", event_id=None, metadata=None):
    stamp = time.time_ns()
    metadata = metadata or {}
    original = metadata.get("original_started_at") or metadata.get("occurred_at") or metadata.get("first_at")
    if original:
        try:
            stamp = int(datetime.fromisoformat(str(original)).timestamp() * 1_000_000_000)
        except (ValueError, TypeError):
            pass
    elapsed = max(0, float(metadata.get("duration_ms") or 0))
    sid = uuid5(NAMESPACE_URL, str(event_id)).hex[:16] if event_id is not None else uuid4().hex[:16]
    attrs = attributes({**(metadata or {}), **details})
    return {"resourceSpans": [{"resource": {"attributes": attributes({"service.name": "interestread"})},
        "scopeSpans": [{"scope": {"name": "interestread.diagnostics"}, "spans": [{
            "traceId": tid, "spanId": sid, "name": name, "kind": 1,
            "startTimeUnixNano": str(stamp), "endTimeUnixNano": str(stamp + int(elapsed * 1_000_000)),
            "status": {"code": 2 if details.get("exception.type") else 1}, "attributes": attrs,
            "events": [{"name": "exception", "timeUnixNano": str(stamp), "attributes": attrs}] if details.get("exception.type") else [],
        }]}]}]}


def send(payload):
    from src.telemetry.tracing import redact_fields
    def scrub(value):
        if isinstance(value, list):
            return [scrub(v) for v in value]
        if isinstance(value, dict):
            result = {k:scrub(v) for k,v in value.items()}
            if "key" in result and "value" in result and redact_fields({result["key"]: "probe"})[result["key"]] == "[REDACTED]":
                result["value"] = {"stringValue": "[REDACTED]"}
            return redact_fields(result)
        return redact_fields(value)
    payload = scrub(payload)
    config = settings()
    try:
        with httpx.Client(trust_env=config.trust_env, timeout=3) as client:
            response = client.post(str(config.endpoint), json=payload)
            if response.status_code in (400, 401, 403, 404, 405, 413, 415):
                raise TraceRejected("Trace 拒绝诊断，原记录保留待排查")
            response.raise_for_status()
            result = response.json() if response.content else {}
        if int((result.get("partialSuccess") or {}).get("rejectedSpans", 0)):
            raise TraceRejected("Trace 未完整接收诊断，原记录保留")
    except (httpx.HTTPError, ValueError, TypeError):
        raise TraceUnavailable("Trace 暂不可用，诊断待投递数据保留") from None


def record(details, *, run_id=None, tid=None, event_id=None, name="diagnostic", metadata=None, strict=False):
    from src.telemetry.tracing import trace_id
    tid = tid or trace_id(run_id or uuid4())
    payload = diagnostic_payload(tid, details, name=name, event_id=event_id,
                                 metadata={**(metadata or {}), **({"run_id": str(run_id)} if run_id else {})})
    if strict:
        send(payload)
    else:
        TraceQueue().put(payload)
        # 非 Span 异常也启动补报线程，恢复后无需等待下一次业务 Span。
        from src.telemetry.tracing import _provider
        _provider(os.getpid())
    return tid


def iter_spans(payload):
    for resource in payload.get("resourceSpans", []):
        for scope in resource.get("scopeSpans", []):
            yield from scope.get("spans", [])


def sdk_payload(spans):
    from google.protobuf.json_format import MessageToDict
    from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
    from src.telemetry.tracing import redact, redact_fields
    payload = MessageToDict(encode_spans(spans), use_integers_for_enums=True)

    def clean(value):
        if isinstance(value, list):
            return [clean(item) for item in value]
        if isinstance(value, dict):
            result = {key: base64.b64decode(item).hex() if key in ("traceId", "spanId", "parentSpanId") else clean(item)
                      for key, item in value.items()}
            if "key" in result and "value" in result and redact_fields({result["key"]: "probe"})[result["key"]] == "[REDACTED]":
                result["value"] = {"stringValue": "[REDACTED]"}
            return result
        return redact(value) if isinstance(value, str) else value
    return clean(payload)


class DurableSpanExporter(SpanExporter):
    def __init__(self):
        self.queue = TraceQueue()
        self.lock = threading.Lock()
        self.retry_at = 0
        self.stopped = threading.Event()
        self.wake = threading.Event()
        self.thread = threading.Thread(target=self._replay, name="trace-replay", daemon=True)
        self.thread.start()

    def _replay(self):
        while not self.stopped.is_set():
            self.wake.wait(30)
            self.wake.clear()
            if not self.stopped.is_set():
                self.force_flush(timeout_millis=3000)

    def export(self, spans):
        try:
            self.queue.put(sdk_payload(spans))
            self.wake.set()
            return SpanExportResult.SUCCESS
        except Exception:
            import logging
            logging.getLogger(__name__).error("trace_queue_write_failed")
            return SpanExportResult.FAILURE

    def force_flush(self, timeout_millis=30000):
        if _device or not settings().enabled or time.monotonic() < self.retry_at:
            return False
        with self.lock:
            deadline = time.monotonic() + timeout_millis / 1000
            try:
                for row in self.queue.pending(16):
                    if time.monotonic() >= deadline:
                        return False
                    try:
                        send(row["payload"])
                    except TraceRejected:
                        # OTLP 禁止自动重试部分成功；保留到隔离队列等待排查。
                        self.queue.quarantine([row["id"]])
                        continue
                    self.queue.acknowledge([row["id"]])
                return True
            except Exception:
                self.retry_at = time.monotonic() + 30
                return False

    def shutdown(self):
        self.stopped.set()
        self.wake.set()
        self.force_flush(timeout_millis=3000)
