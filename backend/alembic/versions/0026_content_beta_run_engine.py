"""Add engine column to content_beta_runs

The beta pipeline now has two extractors: "llm" (extract_beta, one OpenAI call)
and "deterministic" (extract_deterministic, no model call). The engine was being
stored only inside the debug JSON blob. The section workspace needs to aggregate
runs by engine in SQL (latest deterministic run per URL, per-section coverage),
which is awkward and non-portable against a JSON column. This promotes engine to
a real indexed column.

Backfilled from debug.engine where present; everything else defaults to "llm"
(every run predating the deterministic extractor was an LLM run).

Revision ID: 0026_content_beta_run_engine
Revises: 0025_prodcat_brand_id
Create Date: 2026-06-22
"""
from alembic import op
import sqlalchemy as sa


revision = "0026_content_beta_run_engine"
down_revision = "0025_prodcat_brand_id"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "content_beta_runs",
        sa.Column(
            "engine",
            sa.String(length=32),
            nullable=False,
            server_default="llm",
        ),
    )
    op.create_index(
        "ix_content_beta_runs_engine",
        "content_beta_runs",
        ["engine"],
    )

    # Best-effort backfill from the debug JSON. JSON extraction differs across
    # dialects (SQLite json_extract returns the bare string; MySQL JSON_EXTRACT
    # returns a quoted scalar needing JSON_UNQUOTE), so branch on the dialect and
    # swallow failures — new rows write the column directly, and the only
    # deterministic rows that exist pre-migration are local dev (SQLite).
    bind = op.get_bind()
    dialect = bind.dialect.name
    try:
        if dialect == "mysql":
            bind.execute(
                sa.text(
                    "UPDATE content_beta_runs "
                    "SET engine = 'deterministic' "
                    "WHERE JSON_UNQUOTE(JSON_EXTRACT(debug, '$.engine')) = 'deterministic'"
                )
            )
        else:  # sqlite (and other json_extract-capable dialects)
            bind.execute(
                sa.text(
                    "UPDATE content_beta_runs "
                    "SET engine = 'deterministic' "
                    "WHERE json_extract(debug, '$.engine') = 'deterministic'"
                )
            )
    except Exception:
        # Non-fatal: the column already defaults to 'llm'.
        pass


def downgrade() -> None:
    op.drop_index("ix_content_beta_runs_engine", table_name="content_beta_runs")
    op.drop_column("content_beta_runs", "engine")
