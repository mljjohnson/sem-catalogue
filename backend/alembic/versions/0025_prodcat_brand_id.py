"""Add brand_id (PCat brandIdentifier) to prodcat_lookup and products

The catalogue has always tracked brands by NAME (fuzzy) and never stored the
canonical Product Catalogue brandIdentifier, even though the Excel build step
(build_prodcat_lookups_from_excel.py) already computed it and then dropped it
before the DB load. This adds a nullable brand_id column to both tables so the
production refresh (scripts/refresh_prodcat.py) can carry the canonical Brand ID
all the way through to the brand-coverage report.

Nullable + backfilled by the refresh, so no data is lost and old rows simply
have NULL brand_id until the next refresh runs.

Revision ID: 0025_prodcat_brand_id
Revises: 0024_review_pool_region
Create Date: 2026-06-16
"""
from alembic import op
import sqlalchemy as sa


revision = "0025_prodcat_brand_id"
down_revision = "0024_review_pool_region"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "prodcat_lookup",
        sa.Column("brand_id", sa.String(length=64), nullable=True),
    )
    op.create_index(
        "ix_prodcat_lookup_brand_id",
        "prodcat_lookup",
        ["brand_id"],
    )
    op.add_column(
        "products",
        sa.Column("brand_id", sa.String(length=64), nullable=True),
    )
    op.create_index(
        "ix_products_brand_id",
        "products",
        ["brand_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_products_brand_id", table_name="products")
    op.drop_column("products", "brand_id")
    op.drop_index("ix_prodcat_lookup_brand_id", table_name="prodcat_lookup")
    op.drop_column("prodcat_lookup", "brand_id")
