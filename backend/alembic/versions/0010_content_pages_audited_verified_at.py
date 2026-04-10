"""Add audited_verified_at to content_pages

Revision ID: 0010_content_pages_audited_verified_at
Revises: 0009_content_listings_is_lto
Create Date: 2026-04-10

Editorial "Audited & Verified" timestamp parsed from on-page HTML (distinct from
article:modified_time meta).
"""

from alembic import op
import sqlalchemy as sa

revision = "0010_content_pages_audited_verified_at"
down_revision = "0009_content_listings_is_lto"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "content_pages",
        sa.Column("audited_verified_at", sa.DateTime(), nullable=True),
    )


def downgrade():
    op.drop_column("content_pages", "audited_verified_at")
