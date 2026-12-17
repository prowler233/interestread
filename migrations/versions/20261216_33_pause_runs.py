"""Allow explicit pause for runs and their analysis sessions."""
from alembic import op

revision = "20261216_33"
down_revision = "20261216_32"
branch_labels = depends_on = None


def status_constraint(table, name, states):
    op.drop_constraint(name, table, type_="check")
    op.create_check_constraint(name, table, "status IN (" + ", ".join(repr(state) for state in states) + ")")


TERMINAL = ("success", "partial", "failed", "cancelled")


def upgrade():
    status_constraint("processing_runs", "ck_processing_run_status", ("queued", "running", "paused", *TERMINAL))
    status_constraint("analysis_sessions", "ck_analysis_status", ("running", "paused", *TERMINAL))


def downgrade():
    op.execute("UPDATE processing_runs SET status = 'failed', finished_at = now() WHERE status = 'paused'")
    op.execute("UPDATE analysis_sessions SET status = 'failed', finished_at = now(), "
               "termination_reason = 'worker_interrupted' WHERE status = 'paused'")
    status_constraint("analysis_sessions", "ck_analysis_status", ("running", *TERMINAL))
    status_constraint("processing_runs", "ck_processing_run_status", ("queued", "running", *TERMINAL))
