"""可选的 MySQL 匹配记录；不再新建或写入原文归档。"""

from functools import lru_cache
from hashlib import sha256
from pathlib import Path
from sqlalchemy import create_engine, inspect, text
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[2]


def digest(value):
    return sha256(value.encode()).hexdigest()


def configured():
    import os

    local = ROOT / ".state/mysql-local/url"
    dsn = os.getenv("NEWS_MYSQL_URL") or dotenv_values(ROOT / ".env").get("NEWS_MYSQL_URL")
    if not dsn and local.exists():
        dsn = local.read_text().strip()
    return dsn


@lru_cache
def archive():
    dsn = configured()
    if not dsn:
        raise RuntimeError("请配置 NEWS_MYSQL_URL 后再执行资讯处理")
    engine = create_engine(dsn, pool_pre_ping=True, hide_parameters=True)
    with engine.begin() as db:
        db.exec_driver_sql("""CREATE TABLE IF NOT EXISTS news_matches(
            owner CHAR(36), run_id CHAR(36), url_hash CHAR(64), query_hash CHAR(64),
            result JSON NOT NULL, updated DATETIME NOT NULL,
            PRIMARY KEY(owner,run_id,url_hash,query_hash), INDEX(updated)
        ) CHARACTER SET utf8mb4""")
    return engine


def expire(days, batch):
    with archive().begin() as db:
        tables = ["news_matches"]
        if inspect(db).has_table("raw_news"):
            tables.append("raw_news")
        for table in tables:
            db.execute(
                text(
                    f"DELETE FROM {table} WHERE updated < UTC_TIMESTAMP() - INTERVAL :days DAY LIMIT :batch"
                ),
                dict(days=days, batch=batch),
            )
