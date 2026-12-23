"""MySQL storage adapter: UTC values, JSON expressions and atomic write results.

The domain layer keeps SQLAlchemy expressions; MySQL-specific differences live here.
"""
from datetime import UTC
from sqlalchemy import JSON, DateTime, select, event, text, Uuid as SAUuid
from uuid import UUID
from sqlalchemy.dialects.mysql import DATETIME
from sqlalchemy.dialects.mysql.dml import Insert
from sqlalchemy.engine import make_url
from sqlalchemy.engine.result import IteratorResult, SimpleResultMetaData
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker as _sessionmaker
from sqlalchemy.ext.asyncio import create_async_engine as _create_async_engine
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql import operators
from sqlalchemy.sql.elements import BinaryExpression, UnaryExpression, FunctionFilter
from sqlalchemy.sql.functions import Function
from sqlalchemy.sql.selectable import TableValuedAlias
from sqlalchemy.sql.dml import Update, Delete
from sqlalchemy.types import TypeDecorator


class UTCDateTime(TypeDecorator):
    impl = DateTime
    cache_ok = True

    def __init__(self, timezone=True):
        super().__init__()

    def load_dialect_impl(self, dialect):
        return dialect.type_descriptor(DATETIME(fsp=6))

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError('Database timestamps must be timezone aware')
        return value.astimezone(UTC).replace(tzinfo=None)

    def process_result_value(self, value, dialect):
        return value.replace(tzinfo=UTC) if value is not None else None


class UUIDType(TypeDecorator):
    impl = SAUuid
    cache_ok = True

    def process_bind_param(self, value, dialect):
        return UUID(value) if isinstance(value, str) else value


class JSONDocument(JSON):
    class Comparator(JSON.Comparator):
        @property
        def astext(self):
            return self.as_string()

        def contains(self, other, **kwargs):
            from sqlalchemy import func, type_coerce
            return func.json_contains(self.expr, type_coerce(other, JSONDocument)) == 1

    comparator_factory = Comparator


class ConflictInsert(Insert):
    inherit_cache = False
    _ignore_duplicate = False
    _conflict_columns = ()

    @property
    def excluded(self):
        return self.inserted

    def on_conflict_do_nothing(self, index_elements=None):
        statement = self._generate()
        statement._ignore_duplicate = True
        statement._conflict_columns = tuple(index_elements or ())
        return statement

    def on_conflict_do_update(self, index_elements=None, set_=None, **kwargs):
        if kwargs:
            raise ValueError('Unsupported conflict policy')
        return self.on_duplicate_key_update(dict(set_))


def insert(table):
    return ConflictInsert(table)


def _rows(columns, rows, rowcount=None):
    result = IteratorResult(SimpleResultMetaData([c.key for c in columns]), iter(rows))
    result.rowcount = len(rows) if rowcount is None else rowcount
    return result


class MySQLSession(AsyncSession):
    async def execute(self, statement, params=None, **kwargs):
        from sqlalchemy.sql import visitors
        from sqlalchemy.sql.selectable import SelectBase
        from sqlalchemy import tuple_, false
        returning = tuple(getattr(statement, '_returning', ()))
        columns = tuple(c for entity in returning for c in
                        (tuple(entity.c) if hasattr(entity, 'c') else (entity,)))
        if returning:
            statement = statement._generate()
            statement._returning = ()
        selected = None
        if isinstance(statement, (Update, Delete)) and (returning or any(
            isinstance(node, SelectBase) for criterion in statement._where_criteria for node in visitors.iterate(criterion))):
            # Select and lock the same rows before mutation: MySQL has no DML RETURNING.
            primary = tuple(statement.table.primary_key.columns)
            locked = (await super().execute(select(*primary, *columns).where(
                *statement._where_criteria).with_for_update(), params)).all()
            selected = [tuple(row[len(primary):]) for row in locked]
            statement = statement._generate()
            statement._where_criteria = ((tuple_(*primary).in_([tuple(row[:len(primary)]) for row in locked])
                                          if locked else false()),)
        if isinstance(statement, ConflictInsert) and statement._ignore_duplicate:
            if isinstance(params, list):
                results = [await self.execute(statement, row, **kwargs) for row in params]
                return _rows(columns, [], sum(r.rowcount for r in results))
            try:
                async with self.begin_nested():
                    result = await super().execute(statement, params, **kwargs)
            except IntegrityError as exc:
                if exc.orig.args[0] != 1062:
                    raise
                # Only ignore collisions on the declared conflict target.
                if statement._conflict_columns:
                    values = dict(params or {})
                    values.update({getattr(c, 'key', c): getattr(v, 'value', v) for c, v in (statement._values or {}).items()})
                    target = [statement.table.c[c] if isinstance(c, str) else c for c in statement._conflict_columns]
                    if not await super().scalar(select(statement.table.c[next(iter(statement.table.primary_key.columns)).key]).where(
                        *(c == values[c.key] for c in target))):
                        raise
                return _rows(columns, [], 0)
        else:
            if isinstance(statement, ConflictInsert) and isinstance(params, list):
                statement = statement.values(params)
                params = None
            result = await super().execute(statement, params, **kwargs)
        if not returning:
            return result
        if isinstance(statement, (Update, Delete)):
            if isinstance(statement, Update):
                selected = (await super().execute(select(*columns).where(*statement._where_criteria))).all()
            return _rows(columns, selected, result.rowcount)
        values = dict(params or {})
        values.update({getattr(c, 'key', c): getattr(v, 'value', v) for c, v in (statement._values or {}).items()})
        predicates = [c == values[c.key] for c in statement.table.primary_key.columns]
        rows = (await super().execute(select(*columns).where(*predicates))).all()
        return _rows(columns, rows, result.rowcount)

    async def scalar(self, statement, params=None, **kwargs):
        return (await self.execute(statement, params, **kwargs)).scalar()

    async def scalars(self, statement, params=None, **kwargs):
        return (await self.execute(statement, params, **kwargs)).scalars()


def async_sessionmaker(*args, **kwargs):
    kwargs.setdefault('class_', MySQLSession)
    return _sessionmaker(*args, **kwargs)


def _release_locks(connection, record):
    if connection is not None and record.info.pop('interestread_named_locks', False):
        import asyncio
        try:
            task = asyncio.current_task()
        except RuntimeError:
            record.invalidate()
            return
        if task is not None and task.cancelling():
            record.invalidate()
            return
        cursor = connection.cursor()
        try:
            cursor.execute('SELECT RELEASE_ALL_LOCKS()')
            cursor.fetchall()
        finally:
            cursor.close()


def create_async_engine(url, **kwargs):
    url = make_url(url).set(drivername='mysql+aiomysql')
    kwargs.setdefault('isolation_level', 'READ COMMITTED')
    kwargs.setdefault('pool_pre_ping', True)
    engine = _create_async_engine(url, **kwargs)
    event.listen(engine.sync_engine, 'checkin', _release_locks)
    return engine


async def notify_workflow(session):
    """Best-effort wakeup; the SQL outbox remains authoritative."""
    from redis.asyncio import Redis
    from src.tasks.settings import QueueSettings
    client = Redis.from_url(QueueSettings().redis_url.get_secret_value(), socket_timeout=1, socket_connect_timeout=1)
    try:
        await client.publish('interestread_workflow', 'ready')
    except Exception:
        pass
    finally:
        await client.aclose()


async def transaction_lock(session, key, *, wait=True):
    name = 'interestread:' + str(key)
    result = await session.scalar(text(
        'SELECT IF(IS_USED_LOCK(:name) = CONNECTION_ID(), 1, GET_LOCK(:name, :timeout))'),
        {'name': name, 'timeout': 60 if wait else 0})
    if wait and result != 1:
        raise TimeoutError('Database transaction lock timed out')
    if result == 1:
        (await session.connection()).info['interestread_named_locks'] = True
    return result == 1


def uuid_text(column):
    """Format emulated CHAR(32) UUID storage as the existing public UUID string."""
    from sqlalchemy import String, func
    value = column.cast(String(32))
    return func.concat(func.substr(value, 1, 8), '-', func.substr(value, 9, 4), '-',
                       func.substr(value, 13, 4), '-', func.substr(value, 17, 4), '-',
                       func.substr(value, 21, 12))


def configure_metadata(metadata):
    """Preserve long payloads and indexed identities using MySQL-native types."""
    from sqlalchemy import String, Text, UniqueConstraint, DDL, Boolean
    from sqlalchemy.dialects.mysql import LONGTEXT
    for table in metadata.tables.values():
        indexed = set(table.primary_key.columns)
        for index in table.indexes:
            indexed.update(index.columns)
        for constraint in table.constraints:
            if isinstance(constraint, UniqueConstraint):
                indexed.update(constraint.columns)
        for column in table.columns:
            if isinstance(column.type, Text):
                column.type = String(191) if column in indexed and column.name not in ('url', 'source_id') else LONGTEXT()
            if column.server_default is not None:
                default = column.server_default.arg
                if isinstance(column.type, Boolean) and isinstance(default, str):
                    column.server_default.arg = text(default)
                elif isinstance(column.type, (JSON, LONGTEXT)) and isinstance(default, str):
                    column.server_default.arg = text("('" + default.replace("'", "''") + "')")
                elif isinstance(column.type, UTCDateTime) and str(default) == 'now()':
                    column.server_default.arg = text('CURRENT_TIMESTAMP(6)')
        for index in table.indexes:
            lengths = {column.name: 191 for column in index.columns if isinstance(column.type, LONGTEXT)}
            if lengths:
                index.dialect_options['mysql']['length'] = lengths
        table.dialect_options['mysql']['engine'] = 'InnoDB'
        table.dialect_options['mysql']['charset'] = 'utf8mb4'
        table.dialect_options['mysql']['collate'] = 'utf8mb4_0900_as_cs'
    feeds = metadata.tables['user_feeds']
    for constraint in list(feeds.constraints):
        if isinstance(constraint, UniqueConstraint) and 'url' in constraint.columns:
            feeds.constraints.remove(constraint)
    statements = {
        'news_items': "ADD COLUMN _owner_scope CHAR(32) GENERATED ALWAYS AS (COALESCE(owner_id, '')) STORED, ADD COLUMN _url_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(normalized_url, 256))) STORED, ADD UNIQUE INDEX uq_news_owner_url (_owner_scope, _url_hash)",
        'collection_observations': "ADD COLUMN _kept_news_item_id CHAR(32) GENERATED ALWAYS AS (CASE WHEN filter_status = 'kept' THEN news_item_id ELSE NULL END) STORED, ADD UNIQUE INDEX uq_kept_observation_run_news (run_id, _kept_news_item_id)",
        'user_feeds': "ADD COLUMN _url_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(url, 256))) STORED, ADD UNIQUE INDEX uq_feed_owner_url (user_id, _url_hash)",
        'analysis_tool_calls': "ADD COLUMN _running_key VARCHAR(191) GENERATED ALWAYS AS (CASE WHEN status = 'running' THEN idempotency_key ELSE NULL END) STORED, ADD UNIQUE INDEX uq_analysis_tool_running_key (session_id, _running_key)",
    }
    for name, ddl in statements.items():
        event.listen(metadata.tables[name], 'after_create', DDL('ALTER TABLE ' + name + ' ' + ddl).execute_if(dialect='mysql'))


@compiles(ConflictInsert, 'mysql')
def compile_insert(element, compiler, **kwargs):
    return compiler.visit_insert(element, **kwargs)


@compiles(Function, 'mysql')
def compile_function(element, compiler, **kwargs):
    name = element.name.lower()
    args = list(element.clauses)
    sql = lambda value: compiler.process(value, **kwargs)
    if name in ('jsonb_build_object', 'jsonb_build_array', 'btrim'):
        name = {'jsonb_build_object': 'JSON_OBJECT', 'jsonb_build_array': 'JSON_ARRAY', 'btrim': 'TRIM'}[name]
        return name + '(' + ', '.join(map(sql, args)) + ')'
    if name == 'jsonb_strip_nulls':
        return "JSON_MERGE_PATCH(JSON_OBJECT(), " + sql(args[0]) + ')'
    if name == 'split_part':
        # The device scheduler compares the first token of a capability.
        if getattr(args[2], 'value', None) != 1:
            raise ValueError('Unsupported split_part index')
        return 'SUBSTRING_INDEX(' + sql(args[0]) + ', ' + sql(args[1]) + ', 1)'
    if name == 'jsonb_agg':
        arg = args[0]
        if isinstance(arg, Function) and arg.name.lower() == 'distinct':
            return 'JSON_KEYS(JSON_OBJECTAGG(' + sql(list(arg.clauses)[0]) + ', 1))'
        return 'JSON_ARRAYAGG(' + sql(arg) + ')'
    if name in ('pg_advisory_xact_lock', 'pg_try_advisory_xact_lock'):
        key = "CONCAT('interestread:', " + sql(args[0]) + ')'
        wait = '0' if name.startswith('pg_try') else '60'
        return f'IF(IS_USED_LOCK({key}) = CONNECTION_ID(), 1, GET_LOCK({key}, {wait}))'
    return compiler.visit_function(element, **kwargs)


@compiles(TableValuedAlias, 'mysql')
def compile_json_table(element, compiler, **kwargs):
    function = element.element
    while isinstance(function, TableValuedAlias):
        function = function.element
    if isinstance(function, Function) and function.name == 'jsonb_array_elements_text':
        value = compiler.process(list(function.clauses)[0], **kwargs)
        name = compiler.preparer.quote(list(element.c)[0].name)
        alias = compiler.preparer.format_alias(element, compiler._truncated_identifier('alias', element.name))
        return f"JSON_TABLE(CAST({value} AS JSON), '$[*]' COLUMNS ({name} VARCHAR(1024) PATH '$')) AS {alias}"
    return compiler.visit_table_valued_alias(element, **kwargs)


@compiles(BinaryExpression, 'mysql')
def compile_binary(element, compiler, **kwargs):
    if getattr(element.operator, 'opstring', None) == '||':
        return 'JSON_MERGE_PRESERVE(' + compiler.process(element.left, **kwargs) + ', ' + compiler.process(element.right, **kwargs) + ')'
    return compiler.visit_binary(element, **kwargs)


@compiles(UnaryExpression, 'mysql')
def compile_null_order(element, compiler, **kwargs):
    if element.modifier in (operators.nulls_first_op, operators.nulls_last_op):
        value = element.element
        base = value.element if isinstance(value, UnaryExpression) else value
        null = 'IS NOT NULL' if element.modifier == operators.nulls_first_op else 'IS NULL'
        return compiler.process(base, **kwargs) + ' ' + null + ' ASC, ' + compiler.process(value, **kwargs)
    return compiler.visit_unary(element, **kwargs)


@compiles(FunctionFilter, 'mysql')
def compile_filtered_count(element, compiler, **kwargs):
    if element.func.name.lower() != 'count':
        raise ValueError('Unsupported filtered aggregate')
    return 'COUNT(CASE WHEN ' + compiler.process(element.criterion, **kwargs) + ' THEN 1 END)'
