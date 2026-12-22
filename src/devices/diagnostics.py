"""Safe, durable connection failures and idempotent delivery after reconnect."""
from contextlib import contextmanager
from datetime import UTC, datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from typing import Literal
from uuid import UUID, uuid4

import httpx
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator


class ConnectionEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: UUID
    details: dict = Field(default_factory=dict)
    reason: Literal["connect_error", "timeout", "network_error", "http_error",
                    "invalid_response", "credential_invalid", "worker_crashed", "pairing_failed"]
    first_at: AwareDatetime
    last_at: AwareDatetime
    attempts: int = Field(ge=1, le=1_000_000)
    http_status: int | None = Field(default=None, ge=100, le=599)
    exit_code: int | None = Field(default=None, ge=-2_147_483_648, le=4_294_967_295)

    @model_validator(mode="after")
    def ordered(self):
        if self.last_at < self.first_at:
            raise ValueError("Failure timestamps are out of order")
        return self


def connection_reason(exc):
    if isinstance(exc, (httpx.TimeoutException, TimeoutError)):
        return "timeout"
    if isinstance(exc, httpx.ConnectError):
        return "connect_error"
    if isinstance(exc, httpx.HTTPStatusError):
        return "credential_invalid" if exc.response.status_code == 401 else "http_error"
    if isinstance(exc, ValueError):
        return "invalid_response"
    return "network_error"


class ConnectionJournal:
    """只在本地暂存脱敏诊断，接收确认后清除。"""
    def __init__(self, credential_file, server):
        key = sha256(server.rstrip("/").encode()).hexdigest()[:20]
        self.path = Path(credential_file).with_name(f"connection-errors-{key}.json")

    def pending(self):
        try:
            rows = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return []
        # Corrupt records must remain on disk for inspection, not be silently overwritten.
        if not isinstance(rows, list):
            raise ValueError("Invalid connection journal")
        return [ConnectionEvent.model_validate(row).model_dump(mode="json") for row in rows]

    def _write(self, rows):
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd, temporary = tempfile.mkstemp(prefix=".connection-", dir=self.path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(rows, handle)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)

    @contextmanager
    def _locked(self):
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(self.path.with_suffix('.lock'), os.O_CREAT | os.O_RDWR, 0o600)
        with os.fdopen(fd, 'a+b') as handle:
            if os.name == 'nt':
                import msvcrt
                if handle.tell() == 0:
                    handle.write(b'0')
                    handle.flush()
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                if os.name == 'nt':
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(handle, fcntl.LOCK_UN)

    def record(self, reason, *, http_status=None, exit_code=None, exc=None):
        from src.telemetry.tracing import exception_details
        details = exception_details(exc) if exc is not None else {}
        with self._locked():
            rows = self.pending()
            stamp = datetime.now(UTC).isoformat()
            previous = next((row for row in reversed(rows)
                             if (row["reason"], row["http_status"], row["exit_code"])
                             == (reason, http_status, exit_code) and row.get('details', {}) == details
                             and row["attempts"] < 1_000_000), None)
            if previous:
                previous.update(last_at=max(stamp, previous["last_at"]), attempts=previous["attempts"] + 1)
            else:
                rows.append(ConnectionEvent(id=uuid4(), reason=reason, first_at=stamp, last_at=stamp,
                                            attempts=1, http_status=http_status, exit_code=exit_code, details=details)
                            .model_dump(mode="json"))
            self._write(rows)
        if exc is not None:
            exc._interestread_diagnostic_queued = True

    def quarantine(self, ids):
        """Trace 明确拒绝的原记录保留在本地，停止自动重投。"""
        with self._locked():
            rows = self.pending()
            selected = [row for row in rows if row['id'] in ids]
            if not selected:
                return
            rejected = ConnectionJournal(self.path, '')
            rejected.path = self.path.with_name('rejected-' + self.path.name)
            previous = {row['id']: row for row in rejected.pending()}
            previous.update({row['id']: row for row in selected})
            rejected._write(list(previous.values()))
            self._write([row for row in rows if row['id'] not in ids])

    def acknowledge(self, delivered):
        acknowledged = {row["id"]: row["attempts"] for row in delivered}
        with self._locked():
            self._write([row for row in self.pending()
                         if acknowledged.get(row["id"], 0) < row["attempts"]])


async def save_connection_events(session, device, events, *, strict=True):
    import asyncio
    from uuid import uuid5
    from sqlalchemy import func, select
    from sqlalchemy.dialects.postgresql import insert
    from src.db.database import now
    from src.db.tables import device_connection_events as table
    from src.telemetry.transport import diagnostic_payload, send, TraceQueue
    from src.telemetry.tracing import trace_id
    pending = []
    payload = {"resourceSpans": []}
    for event in events:
        previous = (await session.execute(select(table.c.attempts, table.c.last_at).where(
            table.c.device_id == device['id'], table.c.event_id == event.id))).one_or_none()
        if previous and previous.attempts >= event.attempts and previous.last_at >= event.last_at:
            continue
        tid = trace_id(uuid5(device['id'], str(event.id)))
        diagnostic = diagnostic_payload(tid, {"exception.type": event.reason, **event.details},
            event_id=f"{device['id']}:{event.id}:{event.attempts}", name="device.connection",
            metadata=dict(first_at=event.first_at.isoformat(), last_at=event.last_at.isoformat(),
                          attempts=event.attempts, http_status=event.http_status, exit_code=event.exit_code))
        payload['resourceSpans'].extend(diagnostic['resourceSpans'])
        pending.append((event, tid))
    if pending:
        if strict:
            await asyncio.to_thread(send, payload)
        else:
            await asyncio.to_thread(TraceQueue().put, payload)
    for event, tid in pending:
        statement = insert(table).values(device_id=device['id'], event_id=event.id, trace_id=tid,
            first_at=event.first_at, last_at=event.last_at, attempts=event.attempts, received_at=now())
        await session.execute(statement.on_conflict_do_update(
            index_elements=[table.c.device_id, table.c.event_id],
            set_={"attempts": func.greatest(table.c.attempts, statement.excluded.attempts),
                  "last_at": func.greatest(table.c.last_at, statement.excluded.last_at)}))
    return [str(event.id) for event in events]


async def save_trace_batches(session, device, batches):
    """设备只可补报本人任务，非任务 Trace 归入当前设备的诊断收据。"""
    import asyncio
    import copy
    import re
    from uuid import uuid5
    from sqlalchemy import select
    from sqlalchemy.dialects.postgresql import insert
    from src.db.tables import processing_runs, device_connection_events as table
    from src.db.database import now
    from src.telemetry.transport import batch_id, iter_spans, send, TraceRejected
    from src.telemetry.tracing import trace_id
    accepted, rejected = [], []
    for batch in batches:
        if len(json.dumps(batch.payload).encode()) > 2_000_000 or batch_id(batch.payload) != batch.id:
            raise ValueError("无效的 Trace 批次")
        payload = copy.deepcopy(batch.payload)
        spans = list(iter_spans(payload))
        if not spans or len(spans) > 256:
            raise ValueError("无效的 Trace 批次")
        receipts = set()
        for span in spans:
            tid = span.get('traceId', '')
            if not re.fullmatch(r'[0-9a-f]{32}', tid) or not re.fullmatch(r'[0-9a-f]{16}', span.get('spanId', '')):
                raise ValueError("无效的 Trace 标识")
            run = (await session.execute(select(processing_runs.c.id, processing_runs.c.owner_id).where(processing_runs.c.trace_id == tid))).one_or_none()
            if run and run.owner_id != device['user_id']:
                raise PermissionError
            if not run:
                span['traceId'] = trace_id(uuid5(device['id'], tid))
                receipts.add(span['traceId'])
        try:
            await asyncio.to_thread(send, payload)
        except TraceRejected:
            rejected.append(str(batch.id))
            continue
        for tid in receipts:
            statement = insert(table).values(device_id=device['id'], event_id=uuid5(batch.id, tid), trace_id=tid,
                first_at=now(), last_at=now(), attempts=1, received_at=now())
            await session.execute(statement.on_conflict_do_nothing())
        accepted.append(str(batch.id))
    return accepted, rejected
