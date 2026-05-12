"""Add report_import_files table

Revision ID: d0e1f2a3b4c5
Revises: c9d0e1f2a3b4
Create Date: 2026-05-12 00:03:00.000000

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from open_webui.migrations.util import get_existing_tables

revision: str = 'd0e1f2a3b4c5'
down_revision: Union[str, None] = 'c9d0e1f2a3b4'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    existing_tables = set(get_existing_tables())

    if 'report_import_files' not in existing_tables:
        op.create_table(
            'report_import_files',
            sa.Column('id', sa.Text(), nullable=False, primary_key=True),
            sa.Column('import_id', sa.Text(), nullable=False),
            sa.Column('report_id', sa.Text(), nullable=True),
            sa.Column('filename', sa.Text(), nullable=False),
            sa.Column('path', sa.Text(), nullable=False),
            sa.Column('created_at', sa.BigInteger(), nullable=False),
        )
        op.create_index(
            'idx_report_import_files_import_id',
            'report_import_files',
            ['import_id'],
        )
        op.create_index(
            'idx_report_import_files_report_id',
            'report_import_files',
            ['report_id'],
        )


def downgrade() -> None:
    op.drop_index('idx_report_import_files_report_id', table_name='report_import_files')
    op.drop_index('idx_report_import_files_import_id', table_name='report_import_files')
    op.drop_table('report_import_files')
