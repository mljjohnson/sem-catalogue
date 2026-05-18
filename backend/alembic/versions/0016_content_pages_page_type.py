"""Add page_type column to content_pages

Revision ID: 0016_content_pages_page_type
Revises: 0015_merge_heads
Create Date: 2026-05-12
"""
from alembic import op
import sqlalchemy as sa


revision = "0016_content_pages_page_type"
down_revision = "0015_merge_heads"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "content_pages",
        sa.Column("page_type", sa.String(length=128), nullable=True),
    )
    op.create_index("ix_content_pages_page_type", "content_pages", ["page_type"])


def downgrade() -> None:
    op.drop_index("ix_content_pages_page_type", table_name="content_pages")
    op.drop_column("content_pages", "page_type")
