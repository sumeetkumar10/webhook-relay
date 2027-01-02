"""Index for counting deliveries in flight

Revision ID: 0005
Revises: 0004

Writes to deliveries wait until the index is built. The limits hold across all workers only once the
workers of step 4 have stopped, because they do not know them.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "ix_deliveries_customer_id_endpoint_id_in_flight",
        "deliveries",
        ["customer_id", "endpoint_id"],
        postgresql_where=sa.text("status = 'in_flight'"),
    )


def downgrade() -> None:
    op.drop_index("ix_deliveries_customer_id_endpoint_id_in_flight", "deliveries")
