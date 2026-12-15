"""MySQL 原文归档与按任务、查询区分的匹配记录。"""

from functools import lru_cache
from hashlib import sha256
from pathlib import Path
from sqlalchemy import create_engine, text, bindparam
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
        db.exec_driver_sql("""CREATE TABLE IF NOT EXISTS raw_news(
            owner CHAR(36), url_hash CHAR(64), payload JSON NOT NULL,
            updated DATETIME NOT NULL, PRIMARY KEY(owner,url_hash), INDEX(updated)
        ) CHARACTER SET utf8mb4""")
        db.exec_driver_sql("""CREATE TABLE IF NOT EXISTS news_matches(
            owner CHAR(36), run_id CHAR(36), url_hash CHAR(64), query_hash CHAR(64),
            result JSON NOT NULL, updated DATETIME NOT NULL,
            PRIMARY KEY(owner,run_id,url_hash,query_hash), INDEX(updated)
        ) CHARACTER SET utf8mb4""")
    return engine


def lookup(owner, urls):
    if not urls:
        return {}
    with archive().connect() as db:
        rows = db.execute(
            text("""SELECT url_hash,JSON_UNQUOTE(JSON_EXTRACT(payload,'$.content'))
            FROM raw_news WHERE owner=:owner AND url_hash IN :keys""").bindparams(
                bindparam("keys", expanding=True)
            ),
            {"owner": str(owner), "keys": [digest(u) for u in urls]},
        )
        return dict(rows.all())


def save(records):
    if not records:
        return
    # 同批同 URL 只落一次，后续重复项不能覆盖首条命中。
    unique = {}
    for record in records:
        unique.setdefault(record["url"], record)
    records = [unique[key] for key in sorted(unique)]
    with archive().begin() as db:
        db.execute(
            text("""INSERT INTO raw_news(owner,url_hash,payload,updated)
            VALUES(:owner,:url,:raw,UTC_TIMESTAMP()) ON DUPLICATE KEY UPDATE
            payload=IF(JSON_UNQUOTE(JSON_EXTRACT(VALUES(payload),'$.content'))='',payload,VALUES(payload)),
            updated=UTC_TIMESTAMP()"""),
            records,
        )
        db.execute(
            text("""INSERT INTO news_matches(owner,run_id,url_hash,query_hash,result,updated)
            VALUES(:owner,:run,:url,:query,:result,UTC_TIMESTAMP()) ON DUPLICATE KEY UPDATE
            result=VALUES(result),updated=UTC_TIMESTAMP()"""),
            records,
        )


def expire(days, batch):
    with archive().begin() as db:
        for table in ("raw_news", "news_matches"):
            db.execute(
                text(
                    f"DELETE FROM {table} WHERE updated < UTC_TIMESTAMP() - INTERVAL :days DAY LIMIT :batch"
                ),
                dict(days=days, batch=batch),
            )
