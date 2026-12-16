"""持久化本机客户端身份并通过已有网页登录会话完成设备配对。"""
from alembic import op
import sqlalchemy as sa

revision = "20261216_27"
down_revision = "20261216_26"
branch_labels = depends_on = None


def upgrade():
    op.add_column("user_devices", sa.Column("client_id", sa.Text(), nullable=True))
    op.create_unique_constraint(
        "uq_user_devices_user_client", "user_devices", ["user_id", "client_id"])
    op.create_table(
        "device_pairings",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("secret_hash", sa.Text(), nullable=False),
        sa.Column("client_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("approved_by", sa.Uuid(), sa.ForeignKey("users.id", ondelete="CASCADE")),
        sa.Column("approved_at", sa.DateTime(timezone=True)),
        sa.Column("claimed_at", sa.DateTime(timezone=True)),
    )
    op.create_index("ix_device_pairings_expires_at", "device_pairings", ["expires_at"])


def downgrade():
    op.drop_index("ix_device_pairings_expires_at", table_name="device_pairings")
    op.drop_table("device_pairings")
    op.drop_constraint("uq_user_devices_user_client", "user_devices", type_="unique")
    op.drop_column("user_devices", "client_id")
