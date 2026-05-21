"""Add prodcat_lookup table for affiliate network attribution

Replaces backend/data/exports/prodcat_affiliate_lookup.csv with a proper DB
table. The CSV approach was brittle: gitignored, drifted on every deploy,
and missing entirely on staging until manually copied. Storing it in MySQL
means the brand-coverage report works the moment a deploy lands and refreshes
are a normal data load instead of a code change.

Columns mirror the CSV one-to-one. Refresh is via
scripts/import_prodcat_lookup.py.

Revision ID: 0021_prodcat_lookup
Revises: 0020_align_url_normalized_collation
Create Date: 2026-05-21
"""
from alembic import op
import sqlalchemy as sa


revision = "0021_prodcat_lookup"
down_revision = "0020_align_url_normalized_collation"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "prodcat_lookup",
        sa.Column("product_id", sa.String(length=64), primary_key=True),
        sa.Column("brand_name", sa.String(length=255), nullable=True),
        sa.Column("publisher", sa.String(length=128), nullable=True),
        sa.Column("affiliate_network", sa.String(length=128), nullable=True),
        sa.Column("url_type", sa.String(length=64), nullable=True),
        sa.Column("url", sa.Text(), nullable=True),
        sa.Column("tid_prefix", sa.String(length=128), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.create_index(
        "ix_prodcat_lookup_brand_pub",
        "prodcat_lookup",
        ["brand_name", "publisher"],
    )
    op.create_index(
        "ix_prodcat_lookup_network",
        "prodcat_lookup",
        ["affiliate_network"],
    )


def downgrade() -> None:
    op.drop_index("ix_prodcat_lookup_network", table_name="prodcat_lookup")
    op.drop_index("ix_prodcat_lookup_brand_pub", table_name="prodcat_lookup")
    op.drop_table("prodcat_lookup")
