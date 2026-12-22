"""SQL 保留业务记录；技术诊断送入 Trace（暂不可用时写入本地待投递队列）后移除旧字段。"""
import json
import re
from uuid import NAMESPACE_URL, uuid5

from alembic import op
import sqlalchemy as sa

from src.tasks.failures import business_record, retry_class
from src.telemetry.transport import TraceUnavailable, record
from src.telemetry.tracing import trace_id

revision = "20261218_36"
down_revision = "20261217_35"
branch_labels = depends_on = None


def _record(details, **kwargs):
    # 优先等待 Trace 接收；Trace 服务未启动时原子写入 .state/traces 待投递队列，
    # 不阻断应用启动，服务恢复后由 DurableSpanExporter 自动补报。
    try:
        return record(details, strict=True, **kwargs)
    except TraceUnavailable:
        return record(details, strict=False, **kwargs)


def _move(run_id, event_id, kind, details, **metadata):
    return _record(details, run_id=run_id, event_id=f"migration:{kind}:{event_id}", name=f"legacy.{kind}",
                   metadata=metadata)


def _json_diagnostics(value, run_id, event_id, path=""):
    if isinstance(value, dict):
        if value.get("error_type") or value.get("error_reason") or value.get("exception.type") or (value.get("error") and value.get("message")):
            _move(run_id, f"{event_id}:{path}", "checkpoint", {
                "exception.type": value.get("error_type", value.get("exception.type", value.get("error", "LegacyFailure"))),
                "exception.message": value.get("error_reason", value.get("reason", value.get("message", ""))),
                "exception.stacktrace": value.get("exception.stacktrace", value.get("stacktrace", "")),
            }, stage=value.get("stage"), source_id=value.get("source_id"),
                attempts=value.get("attempts"), http_status=value.get("http_status"), json_path=path)
        if value.get("duration_ms") is not None and not (value.get("error_type") or value.get("exception.type")):
            _move(run_id, f"{event_id}:{path}:elapsed", "stage", {}, duration_ms=value["duration_ms"],
                  stage=value.get("stage", value.get("type")), original_span_id=value.get("span_id"))
        for key, item in value.items():
            _json_diagnostics(item, run_id, event_id, f"{path}/{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _json_diagnostics(item, run_id, event_id, f"{path}/{index}")


def upgrade():
    db = op.get_bind()
    op.add_column("processing_runs", sa.Column("trace_id", sa.String(32)))
    for row in db.execute(sa.text("SELECT id FROM processing_runs")):
        db.execute(sa.text("UPDATE processing_runs SET trace_id=:trace WHERE id=:id"),
                   {"id": row.id, "trace": trace_id(row.id)})
    op.alter_column("processing_runs", "trace_id", nullable=False)

    for name, kind, default in (("id", sa.Uuid(), None), ("source_id", sa.Text(), None),
                                ("attempts", sa.Integer(), "1"), ("error_count", sa.Integer(), "1"),
                                ("trace_id", sa.String(32), None)):
        op.add_column("processing_errors", sa.Column(name, kind, server_default=default))
    for row in db.execute(sa.text("SELECT run_id, occurred_at, stage, error_type, reason FROM processing_errors")).mappings():
        uid = uuid5(NAMESPACE_URL, json.dumps([str(row["run_id"]), str(row["occurred_at"]), row["stage"], row["error_type"]]))
        tid = _move(row["run_id"], uid, "failure", {"exception.type": row["error_type"],
                    "exception.message": row["reason"]}, stage=row["stage"], occurred_at=str(row["occurred_at"]))
        source = re.match(r"^来源 ([^：]+)：", row["reason"] or "")
        db.execute(sa.text("UPDATE processing_errors SET id=:id, trace_id=:trace, source_id=:source "
                           "WHERE run_id=:run AND occurred_at=:at AND stage=:stage AND error_type=:kind"),
                   {"id": uid, "trace": tid, "source": source.group(1) if source else None,
                    "run": row["run_id"], "at": row["occurred_at"], "stage": row["stage"], "kind": row["error_type"]})
    primary = sa.inspect(db).get_pk_constraint("processing_errors")["name"]
    op.drop_constraint(primary, "processing_errors", type_="primary")
    for name in ("id", "run_id", "occurred_at", "stage", "attempts", "error_count", "trace_id"):
        op.alter_column("processing_errors", name, nullable=False)
    op.create_primary_key("processing_errors_pkey", "processing_errors", ["id"])
    op.create_index("ix_processing_errors_run_id", "processing_errors", ["run_id"])
    op.drop_column("processing_errors", "error_type")
    op.drop_column("processing_errors", "reason")

    for table in ("analysis_model_calls", "analysis_tool_calls"):
        op.add_column(table, sa.Column("trace_id", sa.String(32)))
        if table == "analysis_model_calls":
            op.add_column(table, sa.Column("retry_class", sa.Text()))
        rows = db.execute(sa.text(f"SELECT c.*, s.run_id FROM {table} c JOIN analysis_sessions s ON s.id=c.session_id")).mappings()
        for row in rows:
            result = row.get("result") or {}
            usage = row.get("usage") or {}
            tid = trace_id(row["run_id"])
            if row["error_type"] or row["duration_ms"] is not None or usage.get("http_status"):
                _move(row["run_id"], row["id"], table, {"exception.type": row["error_type"],
                      "exception.message": result.get("message", "")}, stage="model" if table == "analysis_model_calls" else "tool",
                      status=row["status"], duration_ms=row["duration_ms"], http_status=usage.get("http_status", result.get("http_status")),
                      original_started_at=str(row["started_at"]), original_finished_at=str(row["finished_at"]))
            values = {"id": row["id"], "trace": tid}
            if table == "analysis_model_calls":
                values.update(category=retry_class(row["error_type"], row["status"], usage),
                              usage=json.dumps({key: value for key, value in usage.items() if key not in ("http_status", "input_bytes", "duration_ms")}))
                db.execute(sa.text(f"UPDATE {table} SET trace_id=:trace, retry_class=:category, usage=CAST(:usage AS jsonb) WHERE id=:id"), values)
            else:
                if row["error_type"]:
                    result = {key: value for key, value in result.items() if key not in ("error", "message", "http_status")}
                    result.update(error="tool_failed", trace_id=tid)
                values["result"] = json.dumps(business_record(result, tid)) if row["result"] is not None else "null"
                db.execute(sa.text(f"UPDATE {table} SET trace_id=:trace, result=CAST(:result AS jsonb) WHERE id=:id"), values)
        op.drop_column(table, "error_type")
        op.drop_column(table, "duration_ms")

    for table, column, join, id_column in (
            ("processing_runs", "summary", "", "id"),
            ("task_outbox", "workflow", "", "run_id"),
            ("processing_runs", "source_failures", "", "id"),
            ("device_jobs", "result", "", "id"),
            ("analysis_messages", "content", "JOIN analysis_sessions s ON s.id=t.session_id", "id")):
        run_field = "s.run_id" if join else ("t.run_id" if table in ("task_outbox", "device_jobs") else "t.id")
        for row in db.execute(sa.text(f"SELECT t.{id_column} AS id, {run_field} AS run_id, t.{column} AS value FROM {table} t {join}")).mappings():
            _json_diagnostics(row["value"], row["run_id"], f"{table}:{row['id']}")
            value = business_record(row["value"], trace_id(row["run_id"]))
            # 老工具消息与调用表采用相同的业务失败结果。
            if table == "analysis_messages" and isinstance(value, dict) and isinstance(value.get("result"), dict):
                result = value["result"]
                if result.get("error"):
                    result.update(error="tool_failed", trace_id=trace_id(row["run_id"]))
                    result.pop("message", None)
                    result.pop("http_status", None)
            if value != row["value"]:
                db.execute(sa.text(f"UPDATE {table} SET {column}=CAST(:value AS jsonb) WHERE {id_column}=:id"),
                           {"id": row["id"], "value": json.dumps(value)})

    op.add_column("task_outbox", sa.Column("delivery_failed", sa.Boolean(), nullable=False, server_default=sa.false()))
    for row in db.execute(sa.text("SELECT run_id,last_error FROM task_outbox WHERE last_error IS NOT NULL")).mappings():
        _move(row["run_id"], row["run_id"], "dispatch", {"exception.type": row["last_error"]}, stage="dispatch")
    op.execute("UPDATE task_outbox SET delivery_failed=(last_error IS NOT NULL)")
    op.drop_column("task_outbox", "last_error")

    op.add_column("device_connection_events", sa.Column("trace_id", sa.String(32)))
    for row in db.execute(sa.text("SELECT * FROM device_connection_events")).mappings():
        tid = trace_id(uuid5(row["device_id"], str(row["event_id"])))
        _record({"exception.type": row["reason"], "exception.message": row["reason"]}, tid=tid,
                event_id=row["event_id"], name="legacy.device.connection",
                metadata={key: str(row[key]) for key in ("device_id", "attempts", "http_status", "exit_code", "first_at", "last_at")})
        db.execute(sa.text("UPDATE device_connection_events SET trace_id=:trace WHERE device_id=:device AND event_id=:event"),
                   {"trace": tid, "device": row["device_id"], "event": row["event_id"]})
    op.alter_column("device_connection_events", "trace_id", nullable=False)
    for name in ("reason", "http_status", "exit_code"):
        op.drop_column("device_connection_events", name)
    for row in db.execute(sa.text("SELECT id, connection_diagnostics FROM user_devices")).mappings():
        value = row["connection_diagnostics"] or {}
        if value:
            uid = uuid5(row["id"], "legacy-state")
            tid = trace_id(uid)
            _record({"exception.type": "DeviceConnectionState", "exception.message": json.dumps(value)}, tid=tid,
                    event_id=uid, name="legacy.device.state", metadata={"device_id": str(row["id"])})
            db.execute(sa.text("INSERT INTO device_connection_events(device_id,event_id,trace_id,first_at,last_at,attempts,received_at) "
                               "VALUES(:device,:event,:trace,now(),now(),1,now()) ON CONFLICT DO NOTHING"),
                       {"device": row["id"], "event": uid, "trace": tid})
        current = {key: value for key, value in value.get("current", {}).items() if value == "login_required"}
        db.execute(sa.text("UPDATE user_devices SET connection_diagnostics=CAST(:value AS jsonb) WHERE id=:id"),
                   {"id": row["id"], "value": json.dumps({"current": current})})


def downgrade():
    # 技术详情继续由 Trace 保存；旧版字段恢复为引用，不能伪造原异常。
    op.add_column("processing_errors", sa.Column("error_type", sa.Text()))
    op.add_column("processing_errors", sa.Column("reason", sa.Text()))
    op.execute("UPDATE processing_errors SET error_type='TraceReference:'||id::text, reason='Trace ID: '||trace_id")
    op.drop_constraint("processing_errors_pkey", "processing_errors", type_="primary")
    op.create_primary_key("processing_errors_pkey", "processing_errors", ["run_id", "occurred_at", "stage", "error_type"])
    op.alter_column("processing_errors", "reason", nullable=False)
    op.drop_index("ix_processing_errors_run_id", table_name="processing_errors")
    for name in ("id", "source_id", "attempts", "error_count", "trace_id"):
        op.drop_column("processing_errors", name)
    for table in ("analysis_model_calls", "analysis_tool_calls"):
        op.add_column(table, sa.Column("error_type", sa.Text()))
        op.add_column(table, sa.Column("duration_ms", sa.Integer()))
        if table == "analysis_model_calls":
            op.execute("UPDATE analysis_model_calls SET error_type=CASE retry_class WHEN 'context_limit' THEN 'ContextOverflow' "
                       "WHEN 'completion_check' THEN 'CompletionIssue' WHEN 'permanent' THEN 'Permanent:TraceReference' "
                       "WHEN 'access_denied' THEN 'Permanent:TraceReference' ELSE 'TraceReference' END WHERE retry_class IS NOT NULL")
            op.drop_column(table, "retry_class")
        op.drop_column(table, "trace_id")
    op.add_column("task_outbox", sa.Column("last_error", sa.Text()))
    op.execute("UPDATE task_outbox SET last_error='TraceReference' WHERE delivery_failed")
    op.drop_column("task_outbox", "delivery_failed")
    op.add_column("device_connection_events", sa.Column("reason", sa.Text(), nullable=False, server_default="network_error"))
    op.add_column("device_connection_events", sa.Column("http_status", sa.Integer()))
    op.add_column("device_connection_events", sa.Column("exit_code", sa.BigInteger()))
    op.drop_column("device_connection_events", "trace_id")
    op.drop_column("processing_runs", "trace_id")
