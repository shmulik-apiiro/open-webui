"""Add benchmark_export table

Revision ID: a1b2c3d4e5f7
Revises: f1e2d3c4b5a6
Create Date: 2026-05-13 00:00:00.000000
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from open_webui.migrations.util import get_existing_tables

revision: str = 'a1b2c3d4e5f7'
down_revision: Union[str, None] = 'f1e2d3c4b5a6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    existing_tables = set(get_existing_tables())
    if 'benchmark_export' not in existing_tables:
        op.create_table(
            'benchmark_export',
            sa.Column('id', sa.Text(), primary_key=True, nullable=False),
            sa.Column('admin_user_id', sa.Text(), nullable=False),
            sa.Column('label', sa.Text(), nullable=False),
            sa.Column('s3_key', sa.Text(), nullable=False, unique=True),
            sa.Column('record_count', sa.BigInteger(), nullable=False, default=0),
            sa.Column('created_at', sa.BigInteger(), nullable=False),
        )
        op.create_index('idx_benchmark_export_admin', 'benchmark_export', ['admin_user_id'])


def downgrade() -> None:
    op.drop_index('idx_benchmark_export_admin', table_name='benchmark_export')
    op.drop_table('benchmark_export')
