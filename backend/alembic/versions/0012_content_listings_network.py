"""Add network column to content_listings

Revision ID: 0012_content_listings_network
Revises: 0011_content_listings_link_follow
Create Date: 2026-04-14

Stores partner-network labels (Rakuten/Impact/CJ/etc.) separately from
brand_name for content catalogue listings.
"""

from alembic import op
import sqlalchemy as sa

revision = "0012_content_listings_network"
down_revision = "0011_content_listings_link_follow"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "content_listings",
        sa.Column("network", sa.String(length=128), nullable=True),
    )
    op.create_index("ix_content_listings_network", "content_listings", ["network"], unique=False)


def downgrade():
    op.drop_index("ix_content_listings_network", table_name="content_listings")
    op.drop_column("content_listings", "network")
