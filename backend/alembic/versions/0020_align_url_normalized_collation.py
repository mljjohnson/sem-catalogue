"""Align page_publish_status / page_ads_traffic collations to utf8mb4_unicode_ci

We had MySQL 8 default (utf8mb4_0900_ai_ci) on the new tables but the existing
pages_sem_inventory uses utf8mb4_unicode_ci. The collation mismatch forces a
COLLATE coercion in every JOIN, which prevents index use and makes the
brand-coverage query much slower than it needs to be.

This migration aligns the new tables' url_normalized columns to match
pages_sem_inventory, so the JOIN can use the index directly.

Revision ID: 0020_align_url_normalized_collation
Revises: 0019_pages_sem_inventory_url_normalized
Create Date: 2026-05-21
"""
from alembic import op


revision = "0020_align_url_normalized_collation"
down_revision = "0019_pages_sem_inventory_url_normalized"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # MODIFY COLUMN ... CHARACTER SET ... COLLATE ... rebuilds the column's
    # secondary indexes. On a few-million-row table this is the slow part —
    # but page_ads_traffic is ~200k rows and page_publish_status is ~5k, so
    # this should complete in under a minute.
    op.execute(
        "ALTER TABLE page_publish_status "
        "MODIFY url_normalized VARCHAR(512) "
        "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL"
    )
    op.execute(
        "ALTER TABLE page_ads_traffic "
        "MODIFY url_normalized VARCHAR(512) "
        "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL"
    )


def downgrade() -> None:
    # Revert to MySQL 8 default. Note: if the server default itself differs,
    # this won't match exactly. Acceptable — these tables were created with
    # the 0900 collation only because that's the server default at create time.
    op.execute(
        "ALTER TABLE page_publish_status "
        "MODIFY url_normalized VARCHAR(512) "
        "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL"
    )
    op.execute(
        "ALTER TABLE page_ads_traffic "
        "MODIFY url_normalized VARCHAR(512) "
        "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL"
    )
