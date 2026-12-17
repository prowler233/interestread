"""Persist safe device connection diagnostics, including the latest failure."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261216_30"
down_revision = "20261216_29"
branch_labels = depends_on = None


def upgrade():
    op.add_column("user_devices", sa.Column("connection_diagnostics", JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")))


def downgrade():
    op.drop_column("user_devices", "connection_diagnostics")
