"""保存个人 Workflow 在两次设备回传之间的私有检查点。"""
from alembic import op
from sqlalchemy import Column
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261216_26"
down_revision = "20261216_25"
branch_labels = depends_on = None


def upgrade():
    op.add_column("task_outbox", Column("workflow", JSONB(), nullable=True))


def downgrade():
    op.drop_column("task_outbox", "workflow")
