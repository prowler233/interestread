"""Add recent-fingerprint SimHash and owner/time lookup index for Workflow ingest."""
from alembic import op
import sqlalchemy as sa

revision = "20261216_32"
down_revision = "20261216_31"
branch_labels = depends_on = None


def upgrade():
    op.add_column("news_items", sa.Column("simhash", sa.String(length=16), nullable=True))
    op.create_index("ix_news_items_owner_last_seen", "news_items", ["owner_id", "last_seen_at"])


def downgrade():
    op.drop_index("ix_news_items_owner_last_seen", table_name="news_items")
    op.drop_column("news_items", "simhash")
