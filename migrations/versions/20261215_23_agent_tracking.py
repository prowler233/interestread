"""Agent 调查允许没有单条种子资讯。"""

from alembic import op

revision = "20261215_23"
down_revision = "20261214_22"
branch_labels = depends_on = None


def upgrade():
    op.alter_column("events", "seed_news_id", nullable=True)


def downgrade():
    op.alter_column("events", "seed_news_id", nullable=False)
