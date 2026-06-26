"""Add prefix indexes on the url columns used by workspace joins

The section workspace joins ContentPage to per-URL run subqueries on the `url`
TEXT columns. Those columns had no index, so MySQL fell back to full scans /
hash joins over ~14k pages, making the dashboard take ~1 minute to load.

MySQL can't index a full TEXT column, so we add prefix indexes (first 190 chars
— safe under the 767-byte utf8mb4 key limit). For content_beta_runs we use a
composite (engine, url) prefix so the per-engine "latest run per url" subqueries
can be served from the index. SQLite ignores prefix lengths but still benefits
from the plain index.

Revision ID: 0027_url_join_indexes
Revises: 0026_content_beta_run_engine
Create Date: 2026-06-22
"""
from alembic import op


revision = "0027_url_join_indexes"
down_revision = "0026_content_beta_run_engine"
branch_labels = None
depends_on = None


_URL_PREFIX = 190


def upgrade() -> None:
    bind = op.get_bind()
    is_mysql = bind.dialect.name == "mysql"

    if is_mysql:
        op.create_index(
            "ix_content_pages_url",
            "content_pages",
            ["url"],
            mysql_length={"url": _URL_PREFIX},
        )
        op.create_index(
            "ix_content_beta_runs_engine_url",
            "content_beta_runs",
            ["engine", "url"],
            mysql_length={"url": _URL_PREFIX},
        )
        op.create_index(
            "ix_content_beta_runs_url",
            "content_beta_runs",
            ["url"],
            mysql_length={"url": _URL_PREFIX},
        )
    else:
        op.create_index("ix_content_pages_url", "content_pages", ["url"])
        op.create_index(
            "ix_content_beta_runs_engine_url",
            "content_beta_runs",
            ["engine", "url"],
        )
        op.create_index("ix_content_beta_runs_url", "content_beta_runs", ["url"])


def downgrade() -> None:
    op.drop_index("ix_content_beta_runs_url", table_name="content_beta_runs")
    op.drop_index("ix_content_beta_runs_engine_url", table_name="content_beta_runs")
    op.drop_index("ix_content_pages_url", table_name="content_pages")
