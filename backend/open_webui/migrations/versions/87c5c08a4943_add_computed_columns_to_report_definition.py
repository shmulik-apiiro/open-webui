"""Add computed_columns to report_definition

Revision ID: 87c5c08a4943
Revises: be758e36a271
Create Date: 2026-05-12 22:15:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "87c5c08a4943"
down_revision: Union[str, None] = "be758e36a271"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "report_definition",
        sa.Column("computed_columns", sa.JSON(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("report_definition", "computed_columns")
