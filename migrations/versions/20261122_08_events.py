"""建立稳定的事件身份，并保存分析时的独立证据版本。"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261122_08"
down_revision = "20261120_07"
branch_labels = None
depends_on = None


def upgrade():
    # 固定本版本结构，不能导入会随着后续版本变化的应用表对象。
    op.create_table("events",
        sa.Column("id", sa.Uuid, primary_key=True),
        sa.Column("seed_news_id", sa.Uuid, sa.ForeignKey("news_items.id"), nullable=False, unique=True),
        sa.Column("title", sa.Text, nullable=False),
        sa.Column("identity", JSONB, nullable=True),
        sa.Column("settings", JSONB, nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False))
    op.create_table("event_news",
        sa.Column("event_id", sa.Uuid, sa.ForeignKey("events.id"), primary_key=True),
        sa.Column("news_item_id", sa.Uuid, sa.ForeignKey("news_items.id"), primary_key=True),
        sa.Column("fingerprint", sa.Text, primary_key=True),
        sa.Column("run_id", sa.Uuid, sa.ForeignKey("processing_runs.id"), nullable=False),
        sa.Column("analyzed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("evidence", JSONB, nullable=False),
        sa.Column("decision", JSONB, nullable=False))


def downgrade():
    op.drop_table("event_news")
    op.drop_table("events")
