"""Persist device connection failures delivered after reconnect."""
from alembic import op
import sqlalchemy as sa

revision = "20261216_31"
down_revision = "20261216_30"
branch_labels = depends_on = None


def upgrade():
    op.create_table("device_connection_events",
        sa.Column("device_id", sa.Uuid(), sa.ForeignKey("user_devices.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("first_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("http_status", sa.Integer()),
        sa.Column("exit_code", sa.BigInteger()),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False))
    op.create_index("ix_device_connection_events_last_at", "device_connection_events", ["device_id", "last_at"])


def downgrade():
    op.drop_table("device_connection_events")
