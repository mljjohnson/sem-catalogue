"""Add route_path to page_views for app-route adoption tracking.

Revision ID: 0029_page_views_route_path
Revises: 0028_content_review_issues
Create Date: 2026-07-13
"""
from alembic import op
import sqlalchemy as sa


revision = "0029_page_views_route_path"
down_revision = "0028_content_review_issues"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "page_views",
        sa.Column("route_path", sa.String(length=512), nullable=True),
    )
    op.create_index("idx_page_views_route_path", "page_views", ["route_path"])


def downgrade() -> None:
    op.drop_index("idx_page_views_route_path", table_name="page_views")
    op.drop_column("page_views", "route_path")
