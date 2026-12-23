"""数据库初始化、执行权版本校验和通用分页查询。"""
from datetime import UTC, datetime
from src.db.initialization import initialize_database

from sqlalchemy import select

from src.db.tables import processing_runs


class ExecutionLost(RuntimeError):
    pass


def now():
    return datetime.now(UTC)


async def guard(session, run_id, version):
    row = (await session.execute(select(processing_runs).where(
        processing_runs.c.id == run_id).with_for_update())).mappings().one_or_none()
    if row is None:
        raise ExecutionLost("批次已删除或执行权已失效")
    if (row["status"] != "running" or row["execution_version"] != version
            or row["summary"].get("progress", {}).get("phase") == "pausing"
            or row["lease_expires_at"] <= now()):
        raise ExecutionLost("批次已取消或执行权已失效")
    return row


async def fetch_page(sessions, query, count_query, *, limit, offset):
    async with sessions() as session:
        total = (await session.execute(count_query)).scalar_one()
        rows = (await session.execute(query.limit(limit).offset(offset))).mappings().all()
        return {"items": [dict(row) for row in rows], "total": total, "limit": limit, "offset": offset}
