"""经业务归属校验后查询 Trace；不以 SQL 或日志回填诊断详情。"""
import re
import httpx
from sqlalchemy import select
from src.db.tables import processing_runs, device_connection_events, user_devices
from src.tasks.runs import require_run, RunNotFound
from src.telemetry.tracing import TraceSettings, redact_fields, trace_id
from src.contracts.errors import classify_failure, error_info

async def trace_diagnostics(sessions, tid, *, owner_id, limit=100, offset=0):
    if not re.fullmatch(r"[0-9a-f]{32}", tid):
        raise RunNotFound
    async with sessions() as session:
        run = await session.scalar(select(processing_runs.c.id).where(
            processing_runs.c.trace_id == tid, processing_runs.c.owner_id == owner_id))
        device = await session.scalar(select(device_connection_events.c.event_id).join(user_devices).where(
            device_connection_events.c.trace_id == tid, user_devices.c.user_id == owner_id)) if run is None and owner_id is not None else None
    if run is None and device is None:
        raise RunNotFound
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=5) as client:
            response = await client.get(str(TraceSettings().query_endpoint).rstrip('/') + '/api/traces/' + tid)
            if response.status_code == 404:
                return dict(trace_id=tid, available=True, items=[], total=0, spans=[])
            response.raise_for_status()
            data = response.json()
        spans, errors = [], []
        for record in data.get('data', []):
            for span in record.get('spans', []):
                tags = {t['key']: t.get('value') for t in span.get('tags', [])}
                events = [{t['key']: t.get('value') for t in log.get('fields', [])} for log in span.get('logs', [])]
                detail = {**tags}
                for event in events:
                    if event.get('exception.type') or event.get('event') == 'exception':
                        detail.update(event)
                item = redact_fields(dict(id=span['spanID'], stage=detail.get('stage', span.get('operationName', '')),
                    at=span.get('startTime'), duration_ms=span.get('duration', 0)/1000,
                    parent_span_id=next((r['spanID'] for r in span.get('references', []) if r.get('refType') == 'CHILD_OF'), None),
                    error_type=detail.get('exception.type'), reason=detail.get('exception.message', ''),
                    stack=detail.get('exception.stacktrace', ''), code_file=detail.get('code.file.path'),
                    code_line=detail.get('code.line.number'), code_function=detail.get('code.function.name')))
                spans.append(item)
                if item['error_type'] or tags.get('error'):
                    stage = str(item['stage'])
                    item['error'] = error_info(classify_failure(item.get('error_type') or '',
                        'run' if 'model' in stage else stage, detail.get('http.response.status_code'))).model_dump(mode='json')
                    errors.append(item)
        errors.sort(key=lambda item: item.get('at') or 0, reverse=True)
        return dict(trace_id=tid, available=True, items=errors[offset:offset+limit], total=len(errors), spans=spans)
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        return dict(trace_id=tid, available=False, items=[], total=0, spans=[])

async def run_diagnostics(sessions, run_id, *, owner_id, limit, offset):
    run = await require_run(sessions, run_id, owner_id=owner_id)
    return await trace_diagnostics(sessions, run.get('trace_id') or trace_id(run_id), owner_id=owner_id, limit=limit, offset=offset)
