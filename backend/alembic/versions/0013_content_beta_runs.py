"""Add content_beta_runs table for beta extraction pipeline

Revision ID: 0013_content_beta_runs
Revises: 0012_content_listings_network
Create Date: 2026-04-30

Stores results from the beta extraction pipeline (extract_beta.py):
one row per run, with full cards JSON and debug metadata.
"""

from alembic import op
import sqlalchemy as sa

revision = "0013_content_beta_runs"
down_revision = "0012_content_listings_network"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "content_beta_runs",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("run_at", sa.DateTime(), nullable=False),
        sa.Column("model_name", sa.String(128), nullable=True),
        sa.Column("contexts_sent", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("cards_returned", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("cards", sa.JSON(), nullable=False),
        sa.Column("debug", sa.JSON(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_content_beta_runs_run_at", "content_beta_runs", ["run_at"], unique=False
    )


def downgrade():
    op.drop_index("ix_content_beta_runs_run_at", table_name="content_beta_runs")
    op.drop_table("content_beta_runs")
