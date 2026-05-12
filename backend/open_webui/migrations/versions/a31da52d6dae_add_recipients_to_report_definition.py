"""Add recipients to report_definition

Revision ID: a31da52d6dae
Revises: 7c19f8723e63
Create Date: 2026-05-12 21:45:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "a31da52d6dae"
down_revision: Union[str, None] = "7c19f8723e63"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "report_definition",
        sa.Column("recipients", sa.Text(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("report_definition", "recipients")
