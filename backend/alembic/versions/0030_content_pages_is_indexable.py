"""Add Google indexability columns to content_pages.

Revision ID: 0030_content_pages_is_indexable
Revises: 0029_page_views_route_path
Create Date: 2026-07-30
"""
from alembic import op
import sqlalchemy as sa


revision = "0030_content_pages_is_indexable"
down_revision = "0029_page_views_route_path"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "content_pages",
        sa.Column("is_indexable", sa.Boolean(), nullable=True),
    )
    op.add_column(
        "content_pages",
        sa.Column("indexable_checked_at", sa.DateTime(), nullable=True),
    )
    op.add_column(
        "content_pages",
        sa.Column("indexable_source", sa.String(length=32), nullable=True),
    )
    op.create_index(
        "ix_content_pages_is_indexable", "content_pages", ["is_indexable"]
    )


def downgrade() -> None:
    op.drop_index("ix_content_pages_is_indexable", table_name="content_pages")
    op.drop_column("content_pages", "indexable_source")
    op.drop_column("content_pages", "indexable_checked_at")
    op.drop_column("content_pages", "is_indexable")
