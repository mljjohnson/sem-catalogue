"""Add is_lto to content_listings

Revision ID: 0009_content_listings_is_lto
Revises: 0008_content_catalogue
Create Date: 2026-04-06

Distinguishes genuine Limited Time Offers (is_lto=True) from other promotional
callouts (sign-up bonuses, referral codes, etc.) that are captured in
has_promotion / promotion_text but are not strictly LTOs.
"""

from alembic import op
import sqlalchemy as sa

revision = "0009_content_listings_is_lto"
down_revision = "0008_content_catalogue"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "content_listings",
        sa.Column("is_lto", sa.Boolean(), nullable=False, server_default=sa.false()),
    )


def downgrade():
    op.drop_column("content_listings", "is_lto")
