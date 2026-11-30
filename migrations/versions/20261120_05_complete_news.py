"""当前四张业务表结构：完整资讯、采集观察、运行和错误。

历史开发迁移已按用户要求移除。
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20261120_05"
down_revision = None
branch_labels = None
depends_on = None

def upgrade():
# 以下由 Alembic 自动生成，迁移前请按需检查和调整。
    op.create_table('processing_runs',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('execution_version', sa.Integer(), nullable=False),
    sa.Column('lease_expires_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('collected_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('config_snapshot', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('summary', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('source_results', postgresql.JSONB(astext_type=sa.Text()), server_default='[]', nullable=False),
    sa.Column('source_failures', postgresql.JSONB(astext_type=sa.Text()), server_default='[]', nullable=False),
    sa.CheckConstraint("status IN ('running','success','partial','failed','cancelled')", name='ck_processing_run_status'),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_table('news_items',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('title', sa.Text(), nullable=False),
    sa.Column('url', sa.Text(), nullable=False),
    sa.Column('channel', sa.Text(), nullable=False),
    sa.Column('source_id', sa.Text(), nullable=False),
    sa.Column('source_item_id', sa.Text(), nullable=True),
    sa.Column('source_excerpt', sa.Text(), nullable=False),
    sa.Column('content', sa.Text(), nullable=False),
    sa.Column('author', sa.Text(), nullable=True),
    sa.Column('published_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('rank', sa.Integer(), nullable=True),
    sa.Column('source_position', sa.Integer(), nullable=True),
    sa.Column('source_updated_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('version_summary', sa.Text(), server_default='', nullable=False),
    sa.Column('filter_status', sa.Text(), nullable=False),
    sa.Column('filter_reason', sa.Text(), nullable=False),
    sa.Column('tags', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('ai_summary', sa.Text(), nullable=True),
    sa.Column('last_run_id', sa.Uuid(), nullable=False),
    sa.Column('first_seen_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('last_seen_at', sa.DateTime(timezone=True), nullable=False),
    sa.ForeignKeyConstraint(['last_run_id'], ['processing_runs.id'], ),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_table('processing_errors',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('run_id', sa.Uuid(), nullable=False),
    sa.Column('occurred_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('stage', sa.Text(), nullable=False),
    sa.Column('source_id', sa.Text(), nullable=True),
    sa.Column('item_positions', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('error_type', sa.Text(), nullable=False),
    sa.Column('reason', sa.Text(), nullable=False),
    sa.Column('attempts', sa.Integer(), nullable=False),
    sa.Column('http_status', sa.Integer(), nullable=True),
    sa.Column('key', sa.Text(), nullable=False),
    sa.ForeignKeyConstraint(['run_id'], ['processing_runs.id'], ),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_index(op.f('ix_processing_errors_run_id'), 'processing_errors', ['run_id'], unique=False)
    op.create_table('collection_observations',
    sa.Column('run_id', sa.Uuid(), nullable=False),
    sa.Column('position', sa.Integer(), autoincrement=False, nullable=False),
    sa.Column('news_item_id', sa.Uuid(), nullable=False),
    sa.Column('channel', sa.Text(), nullable=False),
    sa.Column('source_id', sa.Text(), nullable=False),
    sa.Column('source_item_id', sa.Text(), nullable=True),
    sa.Column('rank', sa.Integer(), nullable=True),
    sa.Column('source_position', sa.Integer(), nullable=True),
    sa.Column('filter_status', sa.Text(), nullable=False),
    sa.Column('filter_reason', sa.Text(), nullable=False),
    sa.Column('tags', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('ai_summary', sa.Text(), nullable=True),
    sa.CheckConstraint("filter_status IN ('kept','excluded','insufficient','failed')", name='ck_observation_filter_status'),
    sa.ForeignKeyConstraint(['news_item_id'], ['news_items.id'], ),
    sa.ForeignKeyConstraint(['run_id'], ['processing_runs.id'], ),
    sa.PrimaryKeyConstraint('run_id', 'position')
    )
    op.create_index('ix_collection_observations_news_item_id', 'collection_observations', ['news_item_id'], unique=False)
    op.create_index('ix_collection_observations_source_id', 'collection_observations', ['source_id'], unique=False)
    # Alembic 自动生成的迁移语句到此结束。

def downgrade():
# 以下由 Alembic 自动生成，迁移前请按需检查和调整。
    op.drop_index('ix_collection_observations_source_id', table_name='collection_observations')
    op.drop_index('ix_collection_observations_news_item_id', table_name='collection_observations')
    op.drop_table('collection_observations')
    op.drop_index(op.f('ix_processing_errors_run_id'), table_name='processing_errors')
    op.drop_table('processing_errors')
    op.drop_table('news_items')
    op.drop_table('processing_runs')
    # Alembic 自动生成的迁移语句到此结束。
