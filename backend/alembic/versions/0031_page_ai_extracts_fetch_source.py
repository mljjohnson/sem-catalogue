"""Add fetch_source to page_ai_extracts.

Revision ID: 0031_page_ai_extracts_fetch_source
Revises: 0030_content_pages_is_indexable
Create Date: 2026-08-03
"""
from alembic import op
import sqlalchemy as sa


revision = "0031_page_ai_extracts_fetch_source"
down_revision = "0030_content_pages_is_indexable"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "page_ai_extracts",
        sa.Column("fetch_source", sa.String(length=32), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("page_ai_extracts", "fetch_source")
