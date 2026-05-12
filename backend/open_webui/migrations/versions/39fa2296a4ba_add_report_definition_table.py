"""Add report_definition table

Revision ID: 39fa2296a4ba
Revises: f1e2d3c4b5a6
Create Date: 2026-05-12 21:21:12.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "39fa2296a4ba"
down_revision: Union[str, None] = "f1e2d3c4b5a6"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "report_definition",
        sa.Column("id", sa.Text(), primary_key=True, nullable=False, unique=True),
        sa.Column("user_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("where_clause", sa.Text(), nullable=True),
        sa.Column("columns", sa.JSON(), nullable=True),
        sa.Column("created_at", sa.BigInteger(), nullable=False),
    )
    op.create_index("idx_report_definition_user_id", "report_definition", ["user_id"])
    op.create_index("idx_report_definition_created_at", "report_definition", ["created_at"])


def downgrade() -> None:
    op.drop_index("idx_report_definition_created_at", table_name="report_definition")
    op.drop_index("idx_report_definition_user_id", table_name="report_definition")
    op.drop_table("report_definition")
