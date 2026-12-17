"""数据库初始化、执行权版本校验和通用分页查询。"""
from datetime import UTC, datetime
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, pool, select, text
from sqlalchemy.exc import OperationalError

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
            or row["lease_expires_at"] <= now()):
        raise ExecutionLost("批次已取消或执行权已失效")
    return row


async def fetch_page(sessions, query, count_query, *, limit, offset):
    async with sessions() as session:
        total = (await session.execute(count_query)).scalar_one()
        rows = (await session.execute(query.limit(limit).offset(offset))).mappings().all()
        return {"items": [dict(row) for row in rows], "total": total, "limit": limit, "offset": offset}


_INITIALIZE_LOCK = 784257110358301


def initialize_database(url):
    """配置指定的数据库不存在时先创建，再将表结构迁移到最新版本。"""
    engine = create_engine(url, poolclass=pool.NullPool, hide_parameters=True)
    try:
        try:
            connection = engine.connect()
        except OperationalError as exc:
            # libpq 在连接建立阶段发生错误时，可能不会提供 SQLSTATE。
            if not url.database or getattr(exc.orig, "sqlstate", None) not in (None, "3D000"):
                raise
            _create_database(url)
            connection = engine.connect()
        with connection:
            connection.execute(text("SELECT pg_advisory_lock(:key)"), {"key": _INITIALIZE_LOCK})
            connection.commit()
            root = Path(__file__).resolve().parents[2]
            config = Config(str(root / "alembic.ini"))
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
    finally:
        engine.dispose()


def _create_database(url):
    engine = create_engine(url.set(database="postgres"), poolclass=pool.NullPool,
                           isolation_level="AUTOCOMMIT", hide_parameters=True)
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT pg_advisory_lock(:key)"), {"key": _INITIALIZE_LOCK})
            exists = connection.scalar(
                text("SELECT 1 FROM pg_database WHERE datname = :name"), {"name": url.database},
            )
            if not exists:
                name = engine.dialect.identifier_preparer.quote_identifier(url.database)
                connection.exec_driver_sql(f"CREATE DATABASE {name}")
    finally:
        engine.dispose()
