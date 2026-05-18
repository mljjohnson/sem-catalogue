"""Add validation column to content_beta_runs

Revision ID: 0014_beta_run_validation
Revises: 0013_content_beta_runs
Create Date: 2026-05-10
"""
from alembic import op
import sqlalchemy as sa


revision = "0014_beta_run_validation"
down_revision = "0013_content_beta_runs"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "content_beta_runs",
        sa.Column("validation", sa.JSON(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("content_beta_runs", "validation")
