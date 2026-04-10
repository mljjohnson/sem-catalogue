"""Add image/button/name_link_follow to content_listings

Revision ID: 0011_content_listings_link_follow
Revises: 0010_content_pages_audited_verified_at
Create Date: 2026-04-10

SEO "dofollow" signal per anchor: true when a real link exists and rel does not
contain nofollow (complement of nofollow for the same slot).
"""

from alembic import op
import sqlalchemy as sa

revision = "0011_content_listings_link_follow"
down_revision = "0010_content_pages_audited_verified_at"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "content_listings",
        sa.Column("image_link_follow", sa.Boolean(), nullable=True),
    )
    op.add_column(
        "content_listings",
        sa.Column("button_link_follow", sa.Boolean(), nullable=True),
    )
    op.add_column(
        "content_listings",
        sa.Column("name_link_follow", sa.Boolean(), nullable=True),
    )


def downgrade():
    op.drop_column("content_listings", "name_link_follow")
    op.drop_column("content_listings", "button_link_follow")
    op.drop_column("content_listings", "image_link_follow")
