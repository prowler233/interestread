"""建立稳定的事件身份，并保存分析时的独立证据版本。"""
from alembic import op
from src.db.tables import events, event_news

revision = "20261122_08"
down_revision = "20261120_07"
branch_labels = None
depends_on = None


def upgrade():
    events.create(op.get_bind())
    event_news.create(op.get_bind())


def downgrade():
    event_news.drop(op.get_bind())
    events.drop(op.get_bind())
