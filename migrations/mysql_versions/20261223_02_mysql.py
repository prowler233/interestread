"""Commit receipts for idempotent Workflow candidate writes."""
from alembic import op


revision = "mysql_20261223_02"
down_revision = "mysql_20261223_01"
branch_labels = None
depends_on = None


def upgrade():
    op.get_bind().exec_driver_sql(
        "CREATE TABLE IF NOT EXISTS workflow_candidate_receipts ("
        "run_id CHAR(32) NOT NULL, candidate_signature CHAR(64) NOT NULL, "
        "news_item_id CHAR(32) NOT NULL, source_id VARCHAR(191) NOT NULL, "
        "content_hash CHAR(64), committed_at DATETIME(6) NOT NULL, "
        "PRIMARY KEY (run_id, candidate_signature), "
        "INDEX ix_workflow_candidate_receipt_news (news_item_id), "
        "FOREIGN KEY(run_id) REFERENCES processing_runs (id) ON DELETE CASCADE, "
        "FOREIGN KEY(news_item_id) REFERENCES news_items (id) ON DELETE CASCADE"
        ") ENGINE=InnoDB CHARSET=utf8mb4 COLLATE utf8mb4_0900_as_cs"
    )


def downgrade():
    op.get_bind().exec_driver_sql("DROP TABLE workflow_candidate_receipts")
