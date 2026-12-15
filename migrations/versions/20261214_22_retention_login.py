"""设备登录状态与资讯内容清理时间。"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261214_22"
down_revision = "20261214_21"
branch_labels = depends_on = None


def upgrade():
    op.add_column("user_devices", sa.Column("login_status", JSONB, nullable=False, server_default="{}"))
    op.add_column("user_devices", sa.Column("checked_at", sa.DateTime(timezone=True)))
    op.add_column("news_items", sa.Column("purged_at", sa.DateTime(timezone=True)))


def downgrade():
    op.drop_column("news_items", "purged_at")
    op.drop_column("user_devices", "checked_at")
    op.drop_column("user_devices", "login_status")
