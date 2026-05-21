"""Add url_normalized column to pages_sem_inventory

We were joining page_publish_status.url_normalized against the raw url, which
fails for any pages_sem_inventory row with a trailing slash (most of them).
Adding a persisted normalized column lets the JOIN use an index and rescues
the brand rows that are currently invisible.

Revision ID: 0019_pages_sem_inventory_url_normalized
Revises: 0018_simplify_page_publish_status
Create Date: 2026-05-19
"""
from alembic import op
import sqlalchemy as sa


revision = "0019_pages_sem_inventory_url_normalized"
down_revision = "0018_simplify_page_publish_status"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # NULLable to start — populated by the backfill script after migration.
    # Same collation as the rest of pages_sem_inventory (utf8mb4_unicode_ci) so
    # the JOIN against page_publish_status.url_normalized works without COLLATE.
    op.add_column(
        "pages_sem_inventory",
        sa.Column(
            "url_normalized",
            sa.String(length=512, collation="utf8mb4_unicode_ci"),
            nullable=True,
        ),
    )
    # Non-unique index — the same normalized URL appears across multiple historical
    # crawls (different snapshots of the same page).
    op.create_index(
        "ix_pages_sem_inventory_url_normalized",
        "pages_sem_inventory",
        ["url_normalized"],
    )


def downgrade() -> None:
    op.drop_index("ix_pages_sem_inventory_url_normalized", table_name="pages_sem_inventory")
    op.drop_column("pages_sem_inventory", "url_normalized")
