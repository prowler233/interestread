"""add pagination cursor to device jobs."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20261217_35"
down_revision = "20261216_34"
branch_labels = depends_on = None


def upgrade():
    op.add_column("device_jobs", sa.Column("cursor", postgresql.JSONB(astext_type=sa.Text()), nullable=True))


def downgrade():
    op.drop_column("device_jobs", "cursor")
