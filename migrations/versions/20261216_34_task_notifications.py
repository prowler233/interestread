"""Queue notifications when personal runs enter a terminal state."""
from alembic import op
import sqlalchemy as sa

revision = "20261216_34"
down_revision = "20261216_33"
branch_labels = depends_on = None

TABLE = "run_notification_outbox"


def upgrade():
    op.create_table(
        TABLE,
        sa.Column("run_id", sa.Uuid(), sa.ForeignKey("processing_runs.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("execution_version", sa.Integer(), primary_key=True),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
    )
    op.create_index("ix_run_notification_outbox_available_at", TABLE, ["available_at"])
    op.execute("""
        CREATE FUNCTION queue_run_notification() RETURNS trigger LANGUAGE plpgsql AS $notify$
        BEGIN
            INSERT INTO run_notification_outbox (run_id, execution_version, status, available_at)
            SELECT NEW.id, NEW.execution_version, NEW.status, now()
            FROM user_preferences AS preference
            JOIN users AS owner ON owner.id = preference.user_id
            WHERE owner.id = NEW.owner_id AND owner.disabled_at IS NULL
              AND nullif(btrim(preference.preferences ->> 'notification_email'), '') IS NOT NULL
            ON CONFLICT (run_id, execution_version) DO NOTHING;
            RETURN NEW;
        END;
        $notify$
    """)
    op.execute("""
        CREATE TRIGGER notify_on_run_finished
        AFTER UPDATE OF status ON processing_runs FOR EACH ROW
        WHEN (NEW.owner_id IS NOT NULL AND OLD.status IS DISTINCT FROM NEW.status
              AND NEW.status IN ('success', 'partial', 'failed', 'cancelled'))
        EXECUTE FUNCTION queue_run_notification()
    """)


def downgrade():
    op.execute("DROP TRIGGER notify_on_run_finished ON processing_runs")
    op.execute("DROP FUNCTION queue_run_notification()")
    op.drop_table(TABLE)
