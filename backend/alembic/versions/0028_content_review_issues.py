"""Add content_review_issues table — the review 'issue bucket'

While reviewing a catalogued run the user can flag a specific component (or the
whole page) with a short comment. These accumulate into a bucket they can later
review, copy as context, or hand off as a fix campaign. Stored by value
(url/vertical/etc. snapshotted) so a flag survives re-cataloguing.

Revision ID: 0028_content_review_issues
Revises: 0027_url_join_indexes
Create Date: 2026-06-22
"""
from alembic import op
import sqlalchemy as sa


revision = "0028_content_review_issues"
down_revision = "0027_url_join_indexes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "content_review_issues",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("run_id", sa.Integer(), nullable=True),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("vertical", sa.String(length=255), nullable=True),
        sa.Column("page_type", sa.String(length=128), nullable=True),
        sa.Column("region", sa.String(length=8), nullable=True),
        sa.Column("engine", sa.String(length=32), nullable=False, server_default="deterministic"),
        sa.Column("card_type", sa.String(length=64), nullable=True),
        sa.Column("card_index", sa.Integer(), nullable=True),
        sa.Column("component_label", sa.Text(), nullable=True),
        sa.Column("comment", sa.Text(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False, server_default="open"),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("created_by", sa.String(length=255), nullable=True),
        sa.Column("resolved_at", sa.DateTime(), nullable=True),
    )
    op.create_index("ix_content_review_issues_run_id", "content_review_issues", ["run_id"])
    op.create_index("ix_content_review_issues_status", "content_review_issues", ["status"])


def downgrade() -> None:
    op.drop_index("ix_content_review_issues_status", table_name="content_review_issues")
    op.drop_index("ix_content_review_issues_run_id", table_name="content_review_issues")
    op.drop_table("content_review_issues")
