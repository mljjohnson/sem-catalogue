"""Track per-(page_type, vertical) testing status for content prompt routing

Lets the UI mark a path as "Done" once the user has spot-checked
catalogue + validation results on representative URLs. Each row is
keyed by (page_type, vertical) — wildcards are NOT allowed here, only
concrete page types and verticals get a status record (the wildcard
fallback is implicit in the routing logic).

Revision ID: 0022_prompt_path_status
Revises: 0021_prodcat_lookup
Create Date: 2026-05-21
"""
from alembic import op
import sqlalchemy as sa


revision = "0022_prompt_path_status"
down_revision = "0021_prodcat_lookup"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "prompt_path_status",
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=True),
        sa.Column("page_type", sa.String(length=64), nullable=False),
        sa.Column("vertical", sa.String(length=128), nullable=False),
        # One of: untested | in_progress | done | needs_work
        sa.Column("status", sa.String(length=32), nullable=False, server_default="untested"),
        sa.Column("notes", sa.Text(), nullable=True),
        sa.Column("last_tested_at", sa.DateTime(), nullable=True),
        sa.Column("last_tested_by", sa.String(length=255), nullable=True),
        sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("page_type", "vertical", name="uq_prompt_path_status_path"),
    )


def downgrade() -> None:
    op.drop_table("prompt_path_status")
