"""Add report_definition table

Revision ID: a7b8c9d0e1f2
Revises: 56359461a091
Create Date: 2026-05-12 00:00:00.000000

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from open_webui.migrations.util import get_existing_tables

revision: str = 'a7b8c9d0e1f2'
down_revision: Union[str, None] = '56359461a091'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    existing_tables = set(get_existing_tables())

    if 'report_definition' not in existing_tables:
        op.create_table(
            'report_definition',
            sa.Column('id', sa.Text(), nullable=False, primary_key=True),
            sa.Column('user_id', sa.Text(), nullable=False),
            sa.Column('name', sa.Text(), nullable=False),
            sa.Column('where_clause', sa.Text(), nullable=True),
            sa.Column('columns', sa.JSON(), nullable=True),
            sa.Column('created_at', sa.BigInteger(), nullable=False),
        )
        op.create_index(
            'idx_report_definition_user_id',
            'report_definition',
            ['user_id'],
        )


def downgrade() -> None:
    op.drop_index('idx_report_definition_user_id', table_name='report_definition')
    op.drop_table('report_definition')
