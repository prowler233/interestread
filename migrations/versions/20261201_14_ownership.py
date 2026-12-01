"""按用户隔离任务、资讯和事件；既有数据保留在独立系统范围，不自动分配给用户。"""
from alembic import op
import sqlalchemy as sa

revision = "20261201_14"
down_revision = "20261201_13"
branch_labels = None
depends_on = None


def upgrade():
    for table in ("processing_runs", "news_items", "events"):
        op.add_column(table, sa.Column("owner_id", sa.Uuid, nullable=True))
        op.create_foreign_key(f"fk_{table}_owner", table, "users", ["owner_id"], ["id"])
        op.create_index(f"ix_{table}_owner_id", table, ["owner_id"])
    op.alter_column("news_items", "id", comment="用户范围内按 URL 与标题生成 UUID5；系统范围保留既有身份。")


def downgrade():
    # 用户身份已经分区；有个人业务数据时禁止降级混合成共享数据。
    connection = op.get_bind()
    if any(connection.scalar(sa.text(f"SELECT EXISTS (SELECT 1 FROM {table} WHERE owner_id IS NOT NULL)"))
           for table in ("processing_runs", "news_items", "events")):
        raise RuntimeError("存在个人业务数据，不能降级移除用户隔离字段")
    for table in ("events", "news_items", "processing_runs"):
        op.drop_index(f"ix_{table}_owner_id", table_name=table)
        op.drop_constraint(f"fk_{table}_owner", table, type_="foreignkey")
        op.drop_column(table, "owner_id")
    op.alter_column("news_items", "id", comment="资讯身份：按 URL 与标题生成 UUID5，不含来源；正文变化不改变身份。")
