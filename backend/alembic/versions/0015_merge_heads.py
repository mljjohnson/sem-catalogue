"""Merge department + content beta chains into a single head

Revision ID: 0015_merge_heads
Revises: 0010_add_department, 0014_beta_run_validation
Create Date: 2026-05-11

No schema changes — purely a chain merge so `alembic upgrade head` resolves
to one head.
"""

revision = "0015_merge_heads"
down_revision = ("0010_add_department", "0014_beta_run_validation")
branch_labels = None
depends_on = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
