"""Track durable progress for automatically published analysis jobs.

Revision ID: 0006_analysis_publication_jobs
Revises: 0005_analysis_publication
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = '0006_analysis_publication_jobs'
down_revision: str | None = '0005_analysis_publication'
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create one durable publication lifecycle per analysis job."""
    op.create_table(
        'analysis_publication_job',
        sa.Column('publication_id', sa.Uuid(), nullable=False),
        sa.Column('analysis_job_id', sa.Uuid(), nullable=False),
        sa.Column('input_fingerprint', sa.String(length=64), nullable=False),
        sa.Column('epiweek', sa.Integer(), nullable=False),
        sa.Column('analysis_attempt', sa.Integer(), nullable=False),
        sa.Column(
            'status',
            sa.String(length=32),
            server_default='queued',
            nullable=False,
        ),
        sa.Column(
            'current_stage',
            sa.String(length=24),
            server_default='validate',
            nullable=False,
        ),
        sa.Column(
            'completed_stages',
            sa.JSON(),
            server_default='[]',
            nullable=False,
        ),
        sa.Column('evidence', sa.JSON(), server_default='{}', nullable=False),
        sa.Column(
            'attempts', sa.Integer(), server_default='0', nullable=False
        ),
        sa.Column(
            'created_at',
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column('started_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('last_error', sa.String(length=512), nullable=True),
        sa.CheckConstraint(
            "status IN ('queued', 'running', 'failed', "
            "'reconciliation_required', 'succeeded')",
            name='ck_analysis_publication_status',
        ),
        sa.CheckConstraint(
            'attempts >= 0', name='ck_analysis_publication_attempts'
        ),
        sa.ForeignKeyConstraint(
            ['analysis_job_id'],
            ['pipeline.analysis_job.job_id'],
        ),
        sa.PrimaryKeyConstraint('publication_id'),
        sa.UniqueConstraint(
            'analysis_job_id',
            name='uq_analysis_publication_analysis_job',
        ),
        schema='pipeline',
    )
    op.create_index(
        'ix_pipeline_analysis_publication_status_created',
        'analysis_publication_job',
        ['status', 'created_at'],
        schema='pipeline',
    )


def downgrade() -> None:
    """Drop publication progress while retaining analysis history."""
    op.drop_index(
        'ix_pipeline_analysis_publication_status_created',
        table_name='analysis_publication_job',
        schema='pipeline',
    )
    op.drop_table('analysis_publication_job', schema='pipeline')
