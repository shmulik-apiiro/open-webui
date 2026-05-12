"""Add webhook_url to report_definition

Revision ID: 7c19f8723e63
Revises: 39fa2296a4ba
Create Date: 2026-05-12 21:30:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "7c19f8723e63"
down_revision: Union[str, None] = "39fa2296a4ba"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "report_definition",
        sa.Column("webhook_url", sa.Text(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("report_definition", "webhook_url")
