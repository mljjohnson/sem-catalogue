"""Add region (us / uk / ca / au) to content_beta_review_pool.

The original schema keyed on (page_type, vertical) but Forbes has separate
content per market. A FinServ/Best pool that mixes /uk/ + /ca/ + /au/ URLs
isn't useful — you can't sign off on "FinServ/Best" as a whole when each
country has its own DOM quirks and prompt-tuning needs.

Region is derived from the URL path: `/uk/`, `/ca/`, `/au/`, else "us".

Revision ID: 0024_review_pool_region
Revises: 0023_content_beta_review_pool
Create Date: 2026-05-22
"""
from alembic import op
import sqlalchemy as sa


revision = "0024_review_pool_region"
down_revision = "0023_content_beta_review_pool"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Wipe existing pool entries — there's only test data so far, and the
    # new unique constraint would clash with them anyway.
    op.execute("DELETE FROM content_beta_review_pool")

    op.add_column(
        "content_beta_review_pool",
        sa.Column("region", sa.String(length=8), nullable=False, server_default="us"),
    )
    # Replace the (page_type, vertical, url_hash) unique with one that
    # includes region — same URL can legitimately exist in /uk/ and /us/.
    op.drop_constraint("uq_review_pool_path_url", "content_beta_review_pool", type_="unique")
    op.create_unique_constraint(
        "uq_review_pool_region_path_url",
        "content_beta_review_pool",
        ["region", "page_type", "vertical", "url_hash"],
    )
    op.drop_index("ix_review_pool_path", table_name="content_beta_review_pool")
    op.create_index(
        "ix_review_pool_region_path",
        "content_beta_review_pool",
        ["region", "page_type", "vertical"],
    )


def downgrade() -> None:
    op.drop_index("ix_review_pool_region_path", table_name="content_beta_review_pool")
    op.create_index(
        "ix_review_pool_path",
        "content_beta_review_pool",
        ["page_type", "vertical"],
    )
    op.drop_constraint("uq_review_pool_region_path_url", "content_beta_review_pool", type_="unique")
    op.create_unique_constraint(
        "uq_review_pool_path_url",
        "content_beta_review_pool",
        ["page_type", "vertical", "url_hash"],
    )
    op.drop_column("content_beta_review_pool", "region")
