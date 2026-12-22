"""删除已停用的持续追踪事件表。"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261218_38"
down_revision = "20261218_37"
branch_labels = depends_on = None


def upgrade():
    # IF EXISTS 方便在已直接清理过旧表的库上安全重跑迁移。
    op.execute("DROP TABLE IF EXISTS event_news")
    op.execute("DROP TABLE IF EXISTS events")


def downgrade():
    # 仅恢复结构；被删除的事件内容无法恢复。
    op.create_table("events",
        sa.Column("id", sa.Uuid, primary_key=True),
        sa.Column("seed_news_id", sa.Uuid, sa.ForeignKey("news_items.id"), nullable=True, unique=True),
        sa.Column("title", sa.Text, nullable=False),
        sa.Column("identity", JSONB, nullable=True),
        sa.Column("settings", JSONB, nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("owner_id", sa.Uuid, sa.ForeignKey("users.id", name="fk_events_owner"), nullable=True))
    op.create_index("ix_events_owner_id", "events", ["owner_id"])
    op.create_table("event_news",
        sa.Column("event_id", sa.Uuid, sa.ForeignKey("events.id"), primary_key=True),
        sa.Column("news_item_id", sa.Uuid, sa.ForeignKey("news_items.id"), primary_key=True),
        sa.Column("fingerprint", sa.Text, primary_key=True),
        sa.Column("run_id", sa.Uuid, sa.ForeignKey("processing_runs.id", ondelete="SET NULL"), nullable=True),
        sa.Column("analyzed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("evidence", JSONB, nullable=False),
        sa.Column("decision", JSONB, nullable=False))
