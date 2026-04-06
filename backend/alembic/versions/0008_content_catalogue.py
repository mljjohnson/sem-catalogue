"""Add content catalogue tables

Revision ID: 0008_content_catalogue
Revises: 0007_add_products_catalog
Create Date: 2026-04-06

Creates three new tables for the content catalogue (non-SEM) surface:

  content_pages        — page-level inventory, mirrors pages_sem_inventory
                         structure with Airtable sync fields and content-specific
                         aggregate counts (fpo_count, product_card_count).

  content_page_extracts — raw LLM extraction output per run, mirrors
                          page_ai_extracts.

  content_listings     — one row per card (FPO / product card) per extraction
                         run. Full history is preserved via extract_id FK.
                         Captures brand, position, star rating, all link
                         variants (image / button / name), nofollow flags,
                         and promotion / LTO details.
"""
from alembic import op
import sqlalchemy as sa

revision = "0008_content_catalogue"
down_revision = "0007_add_products_catalog"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ------------------------------------------------------------------
    # content_pages
    # ------------------------------------------------------------------
    op.create_table(
        "content_pages",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("page_id", sa.String(64), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("canonical_url", sa.Text(), nullable=False),
        sa.Column("status_code", sa.Integer(), nullable=False),
        sa.Column("primary_category", sa.String(255), nullable=True),
        sa.Column("vertical", sa.String(255), nullable=True),
        sa.Column("first_seen", sa.Date(), nullable=False),
        sa.Column("last_seen", sa.Date(), nullable=False),
        sa.Column("sessions", sa.Integer(), nullable=True),
        sa.Column("catalogued", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("fpo_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("product_card_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("has_promotions", sa.Boolean(), nullable=False, server_default="0"),
        # Airtable sync fields
        sa.Column("airtable_id", sa.String(255), nullable=True),
        sa.Column("channel", sa.String(255), nullable=True),
        sa.Column("team", sa.String(255), nullable=True),
        sa.Column("brand", sa.String(255), nullable=True),
        sa.Column("page_status", sa.String(50), nullable=True),
    )
    op.create_index("idx_content_pages_page_id", "content_pages", ["page_id"])
    op.create_index("idx_content_pages_vertical", "content_pages", ["vertical"])
    op.create_index("idx_content_pages_catalogued", "content_pages", ["catalogued"])

    # ------------------------------------------------------------------
    # content_page_extracts
    # ------------------------------------------------------------------
    op.create_table(
        "content_page_extracts",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("page_id", sa.String(64), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("created_at", sa.String(32), nullable=False),
        sa.Column("html_bytes", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("screenshot_bytes", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("data", sa.JSON(), nullable=False),
    )
    op.create_index("idx_content_page_extracts_page_id", "content_page_extracts", ["page_id"])

    # ------------------------------------------------------------------
    # content_listings
    # ------------------------------------------------------------------
    op.create_table(
        "content_listings",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("page_id", sa.String(64), nullable=False),
        sa.Column("extract_id", sa.Integer(), nullable=False),
        # Card classification
        sa.Column("card_type", sa.String(64), nullable=False),
        sa.Column("position", sa.Integer(), nullable=True),
        sa.Column("is_monetised", sa.Boolean(), nullable=False, server_default="0"),
        # Product identity
        sa.Column("brand_name", sa.String(255), nullable=True),
        sa.Column("product_name", sa.String(512), nullable=True),
        sa.Column("superlative", sa.String(512), nullable=True),
        sa.Column("star_rating", sa.String(16), nullable=True),
        sa.Column("item_id", sa.String(64), nullable=True),
        # CTA
        sa.Column("has_cta", sa.Boolean(), nullable=False, server_default="0"),
        sa.Column("cta_text", sa.String(255), nullable=True),
        # Image/logo link
        sa.Column("image_link_url", sa.Text(), nullable=True),
        sa.Column("image_link_type", sa.String(16), nullable=True),
        sa.Column("image_link_nofollow", sa.Boolean(), nullable=True),
        # CTA button link
        sa.Column("button_link_url", sa.Text(), nullable=True),
        sa.Column("button_link_type", sa.String(16), nullable=True),
        sa.Column("button_link_nofollow", sa.Boolean(), nullable=True),
        # Product name link (LLM template cards only)
        sa.Column("name_link_url", sa.Text(), nullable=True),
        sa.Column("name_link_type", sa.String(16), nullable=True),
        sa.Column("name_link_nofollow", sa.Boolean(), nullable=True),
        # Promotions / LTO
        sa.Column("has_promotion", sa.Boolean(), nullable=False, server_default="0"),
        sa.Column("promotion_text", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(), server_default=sa.text("CURRENT_TIMESTAMP")),
    )
    op.create_index("idx_content_listings_page_id", "content_listings", ["page_id"])
    op.create_index("idx_content_listings_extract_id", "content_listings", ["extract_id"])
    op.create_index("idx_content_listings_brand_name", "content_listings", ["brand_name"])
    op.create_index("idx_content_listings_item_id", "content_listings", ["item_id"])
    op.create_index("idx_content_listings_card_type", "content_listings", ["card_type"])


def downgrade() -> None:
    op.drop_index("idx_content_listings_card_type", table_name="content_listings")
    op.drop_index("idx_content_listings_item_id", table_name="content_listings")
    op.drop_index("idx_content_listings_brand_name", table_name="content_listings")
    op.drop_index("idx_content_listings_extract_id", table_name="content_listings")
    op.drop_index("idx_content_listings_page_id", table_name="content_listings")
    op.drop_table("content_listings")

    op.drop_index("idx_content_page_extracts_page_id", table_name="content_page_extracts")
    op.drop_table("content_page_extracts")

    op.drop_index("idx_content_pages_catalogued", table_name="content_pages")
    op.drop_index("idx_content_pages_vertical", table_name="content_pages")
    op.drop_index("idx_content_pages_page_id", table_name="content_pages")
    op.drop_table("content_pages")
