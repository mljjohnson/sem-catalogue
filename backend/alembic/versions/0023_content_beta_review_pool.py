"""Curated review pool + human-review fields for content-beta paths.

Adds two things:

1. `content_beta_review_pool` — a curated set of URLs per (page_type,
   vertical) combination. The review hub UI shows these URLs grouped by
   path so the team can systematically work through each combo.

2. Human-review fields on `content_beta_runs` — the actual review verdict
   (pass / needs_work / fail) is recorded against a SPECIFIC run, not
   against the pool URL itself. This means re-cataloguing doesn't
   silently invalidate a prior approval; you can also see at a glance
   which run was the one a human signed off on.

Revision ID: 0023_content_beta_review_pool
Revises: 0022_prompt_path_status
Create Date: 2026-05-22
"""
from alembic import op
import sqlalchemy as sa


revision = "0023_content_beta_review_pool"
down_revision = "0022_prompt_path_status"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "content_beta_review_pool",
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=True),
        sa.Column("page_type", sa.String(length=128), nullable=False),
        sa.Column("vertical", sa.String(length=255), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        # url_hash gives us a stable unique key — MySQL can't put a
        # UNIQUE on TEXT directly, so we hash the URL into a varchar.
        sa.Column("url_hash", sa.String(length=64), nullable=False),
        sa.Column("page_id", sa.String(length=64), nullable=True),
        sa.Column("added_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        sa.Column("added_by", sa.String(length=255), nullable=True),
        sa.Column("notes", sa.Text(), nullable=True),
        sa.UniqueConstraint("page_type", "vertical", "url_hash", name="uq_review_pool_path_url"),
    )
    op.create_index(
        "ix_review_pool_path",
        "content_beta_review_pool",
        ["page_type", "vertical"],
    )

    # Human-review fields on content_beta_runs.
    op.add_column(
        "content_beta_runs",
        sa.Column("human_review_status", sa.String(length=32), nullable=True),
    )
    op.add_column(
        "content_beta_runs",
        sa.Column("human_reviewed_by", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "content_beta_runs",
        sa.Column("human_reviewed_at", sa.DateTime(), nullable=True),
    )
    op.add_column(
        "content_beta_runs",
        sa.Column("human_review_notes", sa.Text(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("content_beta_runs", "human_review_notes")
    op.drop_column("content_beta_runs", "human_reviewed_at")
    op.drop_column("content_beta_runs", "human_reviewed_by")
    op.drop_column("content_beta_runs", "human_review_status")
    op.drop_index("ix_review_pool_path", table_name="content_beta_review_pool")
    op.drop_table("content_beta_review_pool")
