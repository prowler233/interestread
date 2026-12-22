"""Serialize MySQL schema initialization without changing application data."""
from pathlib import Path
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, pool, text
from sqlalchemy.exc import OperationalError


def initialize_database(url):
    engine = create_engine(url, poolclass=pool.NullPool, hide_parameters=True)
    try:
        try:
            connection = engine.connect()
        except OperationalError as exc:
            if not url.database or exc.orig.args[0] != 1049:
                raise
            _create_database(url)
            connection = engine.connect()
        with connection:
            acquired = connection.scalar(text("SELECT GET_LOCK('interestread:initialize', 90)"))
            connection.commit()
            if acquired != 1:
                raise RuntimeError('Database migration lock timed out')
            try:
                root = Path(__file__).resolve().parents[2]
                config = Config(str(root / "alembic.ini"))
                config.attributes["connection"] = connection
                command.upgrade(config, "head")
                connection.commit()
            finally:
                connection.execute(text("SELECT RELEASE_LOCK('interestread:initialize')"))
    finally:
        engine.dispose()


def _create_database(url):
    engine = create_engine(url._replace(database=None), poolclass=pool.NullPool,
                           isolation_level='AUTOCOMMIT', hide_parameters=True)
    try:
        with engine.connect() as connection:
            name = engine.dialect.identifier_preparer.quote_identifier(url.database)
            connection.exec_driver_sql(f'CREATE DATABASE IF NOT EXISTS {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs')
    finally:
        engine.dispose()
