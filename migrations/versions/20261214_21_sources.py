"""个人订阅源、绑定设备与受控采集请求。"""
from alembic import op
from sqlalchemy import Column, Uuid, Text, ForeignKey, DateTime, UniqueConstraint, Integer, text
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261214_21"
down_revision = "20261213_20"
branch_labels = depends_on = None


def upgrade():
    op.create_table("user_feeds",
        Column("id", Uuid, primary_key=True),
        Column("user_id", Uuid, ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
        Column("name", Text, nullable=False), Column("url", Text, nullable=False),
        Column("verified_at", DateTime(timezone=True), nullable=False),
        UniqueConstraint("user_id", "url"))
    
    op.create_table("user_devices",
        Column("id", Uuid, primary_key=True),
        Column("user_id", Uuid, ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True),
        Column("name", Text, nullable=False), Column("digest", Text, unique=True, nullable=False),
        Column("capabilities", JSONB, nullable=False), Column("authorized", JSONB, nullable=False),
        Column("seen_at", DateTime(timezone=True)))
    
    op.create_table("device_jobs",
        Column("id", Uuid, primary_key=True),
        Column("device_id", Uuid, ForeignKey("user_devices.id", ondelete="CASCADE"), nullable=False, index=True),
        Column("run_id", Uuid, ForeignKey("processing_runs.id", ondelete="CASCADE"), nullable=False),
        Column("version", Integer, nullable=False), Column("key", Text, nullable=False),
        Column("capability", Text, nullable=False), Column("query", Text),
        Column("item_limit", Integer, nullable=False), Column("expires_at", DateTime(timezone=True), nullable=False),
        Column("claim", Uuid), Column("result", JSONB),
        UniqueConstraint("run_id", "key"))


def downgrade():
    if op.get_bind().scalar(text("SELECT EXISTS (SELECT FROM user_feeds) OR EXISTS (SELECT FROM user_devices)")):
        raise RuntimeError("请先备份并移除个人来源和设备")
    for table in ("device_jobs", "user_devices", "user_feeds"):
        op.drop_table(table)
