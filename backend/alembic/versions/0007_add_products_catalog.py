"""Add products catalog and item_id to page_products

Revision ID: 0007_add_products_catalog
Revises: 0006_add_page_views
Create Date: 2026-02-19

Products table: global product catalog keyed by item_id.
page_products: add item_id, affiliate_url for linking to products and page-specific affiliate links.

Enables:
- Page view: show products with item_id from catalog
- Global search by product ID: find all pages that list a product
"""
from alembic import op
import sqlalchemy as sa

revision = "0007_add_products_catalog"
down_revision = "0006_add_page_views"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Global product catalog - unique products by item_id
    op.create_table(
        "products",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("item_id", sa.String(64), nullable=False, unique=True),
        sa.Column("product_name", sa.String(255), nullable=False),
        sa.Column("brand_name", sa.String(255), nullable=True),
        sa.Column("affiliate_url", sa.Text(), nullable=True),  # canonical/latest
        sa.Column("created_at", sa.DateTime(), server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.Column("updated_at", sa.DateTime(), server_default=sa.text("CURRENT_TIMESTAMP"), onupdate=sa.text("CURRENT_TIMESTAMP")),
    )
    op.create_index("idx_products_item_id", "products", ["item_id"], unique=True)
    op.create_index("idx_products_product_name", "products", ["product_name"])
    op.create_index("idx_products_brand_name", "products", ["brand_name"])

    # Add item_id and affiliate_url to page_products (page-specific product listings)
    with op.batch_alter_table("page_products") as batch_op:
        batch_op.add_column(sa.Column("item_id", sa.String(64), nullable=True))
        batch_op.add_column(sa.Column("affiliate_url", sa.Text(), nullable=True))
    op.create_index("idx_page_products_item_id", "page_products", ["item_id"])


def downgrade() -> None:
    op.drop_index("idx_page_products_item_id", table_name="page_products")
    with op.batch_alter_table("page_products") as batch_op:
        batch_op.drop_column("affiliate_url")
        batch_op.drop_column("item_id")
    op.drop_index("idx_products_brand_name", table_name="products")
    op.drop_index("idx_products_product_name", table_name="products")
    op.drop_index("idx_products_item_id", table_name="products")
    op.drop_table("products")
