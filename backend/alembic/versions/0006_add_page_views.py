"""add page_views table

Revision ID: 0006_add_page_views
Revises: 0005_force_add_products_sqlite
Create Date: 2025-01-20

"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import mysql

# revision identifiers, used by Alembic.
revision = '0006_add_page_views'
down_revision = '0005_force_add_products_sqlite'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        'page_views',
        sa.Column('id', sa.Integer(), autoincrement=True, nullable=False),
        sa.Column('page_id', sa.String(length=64), nullable=False),
        sa.Column('user_email', sa.String(length=255), nullable=True),
        sa.Column('user_name', sa.String(length=255), nullable=True),
        sa.Column('viewed_at', sa.DateTime(), nullable=False, server_default=sa.text('CURRENT_TIMESTAMP')),
        sa.Column('ip_address', sa.String(length=45), nullable=True, comment='IPv6 can be up to 45 characters'),
        sa.Column('user_agent', sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint('id'),
        mysql_engine='InnoDB',
        mysql_charset='utf8mb4',
        mysql_collate='utf8mb4_unicode_ci',
        comment='Tracks page views with user information for analytics'
    )
    op.create_index('idx_page_id', 'page_views', ['page_id'])
    op.create_index('idx_viewed_at', 'page_views', ['viewed_at'])
    op.create_index('idx_user_email', 'page_views', ['user_email'])
    op.create_index('idx_page_id_viewed_at', 'page_views', ['page_id', 'viewed_at'])


def downgrade() -> None:
    op.drop_index('idx_page_id_viewed_at', table_name='page_views')
    op.drop_index('idx_user_email', table_name='page_views')
    op.drop_index('idx_viewed_at', table_name='page_views')
    op.drop_index('idx_page_id', table_name='page_views')
    op.drop_table('page_views')

