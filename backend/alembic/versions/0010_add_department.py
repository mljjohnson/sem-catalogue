"""Add department column to pages_sem_inventory

Revision ID: 0010_add_department
Revises: 0009_content_listings_is_lto
Create Date: 2026-05-06
"""
from alembic import op
import sqlalchemy as sa


revision = "0010_add_department"
down_revision = "0009_content_listings_is_lto"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "pages_sem_inventory",
        sa.Column("department", sa.String(length=255), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("pages_sem_inventory", "department")
