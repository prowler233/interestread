"""Safe, durable connection failures and idempotent delivery after reconnect."""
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
    """Local spool, without URLs, credentials or exception messages."""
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

    def record(self, reason, *, http_status=None, exit_code=None):
        rows = self.pending()
        stamp = datetime.now(UTC).isoformat()
        previous = next((row for row in reversed(rows)
                         if (row["reason"], row["http_status"], row["exit_code"])
                         == (reason, http_status, exit_code) and row["attempts"] < 1_000_000), None)
        if previous:
            previous.update(last_at=max(stamp, previous["last_at"]), attempts=previous["attempts"] + 1)
        else:
            rows.append(ConnectionEvent(id=uuid4(), reason=reason, first_at=stamp, last_at=stamp,
                                        attempts=1, http_status=http_status, exit_code=exit_code)
                        .model_dump(mode="json"))
        self._write(rows)

    def acknowledge(self, delivered):
        acknowledged = {row["id"]: row["attempts"] for row in delivered}
        self._write([row for row in self.pending()
                     if acknowledged.get(row["id"], 0) < row["attempts"]])


async def save_connection_events(session, device, events):
    from sqlalchemy import func
    from sqlalchemy.dialects.postgresql import insert
    from src.db.database import now
    from src.db.tables import device_connection_events as table

    for event in events:
        values = event.model_dump()
        values["event_id"] = values.pop("id")
        statement = insert(table).values(device_id=device["id"], received_at=now(), **values)
        await session.execute(statement.on_conflict_do_update(
            index_elements=[table.c.device_id, table.c.event_id],
            set_={"attempts": func.greatest(table.c.attempts, statement.excluded.attempts),
                  "last_at": func.greatest(table.c.last_at, statement.excluded.last_at)}))
