"""Generations, and indexes for the failed list, replay and paging

Revision ID: 0004
Revises: 0003

Writes to endpoints and deliveries wait until the indexes are built. Stop the workers and APIs of
step 3 before anyone disables an endpoint, because they do not know generations.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util import CommandError

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

PENDING = sa.text("status = 'pending'")
FAILED = sa.text("status = 'failed'")


def upgrade() -> None:
    zero = sa.text("0")
    op.add_column(
        "endpoints", sa.Column("generation", sa.BigInteger(), nullable=False, server_default=zero)
    )
    op.add_column(
        "deliveries",
        sa.Column("endpoint_generation", sa.BigInteger(), nullable=False, server_default=zero),
    )
    # The API could not disable endpoints before. One that was disabled by hand must stay stopped.
    op.execute("UPDATE endpoints SET generation = 1 WHERE status = 'disabled'")
    op.create_check_constraint(op.f("ck_endpoints_generation"), "endpoints", "generation >= 0")
    op.create_check_constraint(
        op.f("ck_deliveries_endpoint_generation"), "deliveries", "endpoint_generation >= 0"
    )
    op.create_index(
        "ix_deliveries_endpoint_id_generation_next_attempt_at_pending",
        "deliveries",
        ["endpoint_id", "endpoint_generation", "next_attempt_at"],
        postgresql_where=PENDING,
    )
    op.drop_index("ix_deliveries_endpoint_id_next_attempt_at_pending", "deliveries")
    op.create_index(
        "ix_deliveries_customer_id_completed_at_id_failed",
        "deliveries",
        ["customer_id", "completed_at", "id"],
        postgresql_where=FAILED,
    )
    op.create_index(
        "ix_deliveries_endpoint_id_completed_at_id_failed",
        "deliveries",
        ["endpoint_id", "completed_at", "id"],
        postgresql_where=FAILED,
    )
    op.create_index(
        "ix_endpoints_customer_id_created_at_id", "endpoints", ["customer_id", "created_at", "id"]
    )


def downgrade() -> None:
    _refuse_to_send_stopped_deliveries()
    op.drop_index("ix_endpoints_customer_id_created_at_id", "endpoints")
    op.drop_index("ix_deliveries_endpoint_id_completed_at_id_failed", "deliveries")
    op.drop_index("ix_deliveries_customer_id_completed_at_id_failed", "deliveries")
    op.create_index(
        "ix_deliveries_endpoint_id_next_attempt_at_pending",
        "deliveries",
        ["endpoint_id", "next_attempt_at"],
        postgresql_where=PENDING,
    )
    op.drop_index("ix_deliveries_endpoint_id_generation_next_attempt_at_pending", "deliveries")
    op.drop_constraint(op.f("ck_deliveries_endpoint_generation"), "deliveries", type_="check")
    op.drop_constraint(op.f("ck_endpoints_generation"), "endpoints", type_="check")
    op.drop_column("deliveries", "endpoint_generation")
    op.drop_column("endpoints", "generation")


def _refuse_to_send_stopped_deliveries() -> None:
    """The older worker does not know generations, so it would send what a disable has stopped."""
    connection = op.get_bind()
    # Before counting, so that nothing can change in between.
    connection.execute(sa.text("LOCK TABLE endpoints, deliveries IN ACCESS EXCLUSIVE MODE"))
    waiting = connection.scalar(
        sa.text(
            "SELECT count(*) FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id"
            " WHERE d.status IN ('pending', 'in_flight') AND d.endpoint_generation < e.generation"
        )
    )
    if waiting:
        raise CommandError(
            f"Cannot downgrade to 0003 yet: {waiting} deliveries were stopped by disabling their"
            " endpoint, but are not marked as failed. The older worker would send them. Let a"
            " worker run until none are left. Nothing was changed."
        )
