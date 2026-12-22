"""MySQL baseline with the existing application schema and constraints."""
from alembic import op
import json
from pathlib import Path

revision = 'mysql_20261222_01'
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    schema = json.loads(Path(__file__).with_name('20261222_01_schema.json').read_text(encoding='utf-8'))
    for statement in schema['statements']:
        op.get_bind().exec_driver_sql(statement)


def downgrade():
    connection = op.get_bind()
    schema = json.loads(Path(__file__).with_name('20261222_01_schema.json').read_text(encoding='utf-8'))
    from sqlalchemy import text
    for name in schema['tables']:
        quoted = connection.dialect.identifier_preparer.quote_identifier(name)
        if connection.scalar(text('SELECT COUNT(*) FROM ' + quoted)):
            raise RuntimeError('数据库包含业务数据或个人业务数据，不能降级删除 MySQL 基线')
    for name in reversed(schema['tables']):
        connection.exec_driver_sql('DROP TABLE ' + connection.dialect.identifier_preparer.quote_identifier(name))
