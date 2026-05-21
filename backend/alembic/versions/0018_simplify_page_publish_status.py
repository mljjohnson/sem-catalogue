"""Drop unused columns from page_publish_status

We over-engineered this table with unpublished_at (derived state),
confidence (quality label), and trailing_30d_clicks (never used). The
brand-coverage report uses first_traffic_date and last_traffic_date directly
as the SEM-active window, so the derived columns are noise.

Revision ID: 0018_simplify_page_publish_status
Revises: 0017_page_ads_traffic
Create Date: 2026-05-19
"""
from alembic import op


revision = "0018_simplify_page_publish_status"
down_revision = "0017_page_ads_traffic"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_index("ix_page_publish_status_unpublished_at", table_name="page_publish_status")
    op.drop_column("page_publish_status", "unpublished_at")
    op.drop_column("page_publish_status", "confidence")
    op.drop_column("page_publish_status", "trailing_30d_clicks")


def downgrade() -> None:
    import sqlalchemy as sa
    op.add_column(
        "page_publish_status",
        sa.Column("trailing_30d_clicks", sa.BigInteger(), nullable=False, server_default="0"),
    )
    op.add_column(
        "page_publish_status",
        sa.Column("confidence", sa.String(length=16), nullable=False, server_default="low"),
    )
    op.add_column(
        "page_publish_status",
        sa.Column("unpublished_at", sa.Date(), nullable=True),
    )
    op.create_index(
        "ix_page_publish_status_unpublished_at",
        "page_publish_status",
        ["unpublished_at"],
    )
