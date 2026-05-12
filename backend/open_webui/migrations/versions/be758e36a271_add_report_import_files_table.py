"""Add report_import_files table

Revision ID: be758e36a271
Revises: a31da52d6dae
Create Date: 2026-05-12 22:00:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "be758e36a271"
down_revision: Union[str, None] = "a31da52d6dae"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "report_import_files",
        sa.Column("id", sa.Text(), primary_key=True, nullable=False, unique=True),
        sa.Column("import_id", sa.Text(), nullable=False),
        sa.Column("report_definition_id", sa.Text(), nullable=True),
        sa.Column("original_filename", sa.Text(), nullable=False),
        sa.Column("stored_path", sa.Text(), nullable=False),
        sa.Column("created_at", sa.BigInteger(), nullable=False),
    )
    op.create_index("idx_report_import_files_import_id", "report_import_files", ["import_id"])


def downgrade() -> None:
    op.drop_index("idx_report_import_files_import_id", table_name="report_import_files")
    op.drop_table("report_import_files")
