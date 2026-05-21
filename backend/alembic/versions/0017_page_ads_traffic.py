"""Add page_ads_traffic and page_publish_status tables

Stores daily Google Ads landing_page_view data per URL, plus a derived
publish-status table used by the brand coverage report to cap end_date when
a URL has stopped receiving any paid traffic.

Revision ID: 0017_page_ads_traffic
Revises: 0016_content_pages_page_type
Create Date: 2026-05-19
"""
from alembic import op
import sqlalchemy as sa


revision = "0017_page_ads_traffic"
down_revision = "0016_content_pages_page_type"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Raw daily traffic per (url_normalized, date, customer_id). url_raw kept for
    # debugging only — joins use url_normalized.
    op.create_table(
        "page_ads_traffic",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("url_normalized", sa.String(length=512), nullable=False),
        sa.Column("url_raw", sa.String(length=2048), nullable=False),
        sa.Column("customer_id", sa.String(length=20), nullable=False),
        sa.Column("date", sa.Date(), nullable=False),
        sa.Column("clicks", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("impressions", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint(
            "url_normalized", "customer_id", "date",
            name="uq_page_ads_traffic_url_cid_date",
        ),
    )
    op.create_index(
        "ix_page_ads_traffic_url_date",
        "page_ads_traffic",
        ["url_normalized", "date"],
    )
    op.create_index(
        "ix_page_ads_traffic_date",
        "page_ads_traffic",
        ["date"],
    )

    # Derived publish status — one row per URL. Recomputed by the sync job.
    op.create_table(
        "page_publish_status",
        sa.Column("url_normalized", sa.String(length=512), primary_key=True),
        sa.Column("first_traffic_date", sa.Date(), nullable=True),
        sa.Column("last_traffic_date", sa.Date(), nullable=True),
        sa.Column("total_clicks", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("trailing_30d_clicks", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("unpublished_at", sa.Date(), nullable=True),
        # 'high' (>= MIN_CLICKS_FOR_SIGNAL historical clicks) or 'low'
        sa.Column("confidence", sa.String(length=16), nullable=False, server_default="low"),
        sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
    )
    op.create_index(
        "ix_page_publish_status_unpublished_at",
        "page_publish_status",
        ["unpublished_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_page_publish_status_unpublished_at", table_name="page_publish_status")
    op.drop_table("page_publish_status")
    op.drop_index("ix_page_ads_traffic_date", table_name="page_ads_traffic")
    op.drop_index("ix_page_ads_traffic_url_date", table_name="page_ads_traffic")
    op.drop_table("page_ads_traffic")
