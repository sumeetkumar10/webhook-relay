"""Attempts, leases, fences and counters

Revision ID: 0003
Revises: 0002
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util import CommandError

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

CHECKS = {
    "status": "status IN ('pending', 'in_flight', 'succeeded', 'failed')",
    "next_attempt_at": "(next_attempt_at IS NULL) = (status IN ('succeeded', 'failed'))",
    "completed_at": "(completed_at IS NOT NULL) = (status IN ('succeeded', 'failed'))",
    "lease_owner": "(lease_owner IS NOT NULL) = (status = 'in_flight')",
    "lease_expires_at": "(lease_expires_at IS NOT NULL) = (status = 'in_flight')",
    "failure_reason": (
        "(failure_reason IS NOT NULL) = (status = 'failed') AND failure_reason IN"
        " ('attempts_exhausted', 'secret_error', 'gone', 'endpoint_disabled')"
    ),
    "counters": ("fence >= 0 AND attempts_in_budget >= 0 AND attempts_in_budget <= attempts_total"),
}


def upgrade() -> None:
    # The server defaults stay, so that an API that still runs the older code can insert deliveries.
    zero = sa.text("0")
    op.add_column(
        "deliveries", sa.Column("fence", sa.BigInteger(), nullable=False, server_default=zero)
    )
    op.add_column("deliveries", sa.Column("lease_owner", sa.Uuid(), nullable=True))
    op.add_column(
        "deliveries", sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True)
    )
    for name in ("attempts_total", "attempts_in_budget"):
        op.add_column(
            "deliveries", sa.Column(name, sa.Integer(), nullable=False, server_default=zero)
        )
    op.add_column("deliveries", sa.Column("failure_reason", sa.Text(), nullable=True))
    op.add_column(
        "deliveries",
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=True,
            server_default=sa.text("now()"),
        ),
    )
    op.add_column(
        "deliveries", sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.execute("UPDATE deliveries SET updated_at = created_at")
    op.alter_column("deliveries", "updated_at", nullable=False)
    op.alter_column("deliveries", "next_attempt_at", nullable=True)
    op.drop_constraint(op.f("ck_deliveries_status"), "deliveries", type_="check")
    for name, condition in CHECKS.items():
        op.create_check_constraint(op.f(f"ck_deliveries_{name}"), "deliveries", condition)
    op.create_index(
        "ix_deliveries_endpoint_id_next_attempt_at_pending",
        "deliveries",
        ["endpoint_id", "next_attempt_at"],
        postgresql_where=sa.text("status = 'pending'"),
    )
    op.create_index(
        "ix_deliveries_lease_expires_at_in_flight",
        "deliveries",
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'in_flight'"),
    )
    op.create_table(
        "attempts",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("delivery_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("outcome", sa.Text(), nullable=False),
        sa.Column("status_code", sa.Integer(), nullable=True),
        sa.Column("duration_ms", sa.Integer(), nullable=True),
        sa.Column("error_type", sa.Text(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_attempts"),
        sa.ForeignKeyConstraint(["delivery_id"], ["deliveries.id"], name="fk_attempts_deliveries"),
        sa.UniqueConstraint(
            "delivery_id", "attempt_number", name="uq_attempts_delivery_id_attempt_number"
        ),
        sa.CheckConstraint("attempt_number >= 1", name=op.f("ck_attempts_attempt_number")),
        sa.CheckConstraint(
            "outcome IN ('in_progress', 'succeeded', 'failed', 'crashed')",
            name=op.f("ck_attempts_outcome"),
        ),
        sa.CheckConstraint(
            "(finished_at IS NULL) = (outcome = 'in_progress')",
            name=op.f("ck_attempts_finished_at"),
        ),
        sa.CheckConstraint(
            "(duration_ms IS NOT NULL) = (outcome IN ('succeeded', 'failed'))",
            name=op.f("ck_attempts_duration_ms"),
        ),
        sa.CheckConstraint(
            "(error_type IS NOT NULL) = (outcome IN ('failed', 'crashed'))",
            name=op.f("ck_attempts_error_type"),
        ),
    )


def downgrade() -> None:
    _refuse_to_lose_history()
    op.drop_table("attempts")
    op.drop_index("ix_deliveries_lease_expires_at_in_flight", "deliveries")
    op.drop_index("ix_deliveries_endpoint_id_next_attempt_at_pending", "deliveries")
    for name in CHECKS:
        op.drop_constraint(op.f(f"ck_deliveries_{name}"), "deliveries", type_="check")
    op.create_check_constraint(op.f("ck_deliveries_status"), "deliveries", "status = 'pending'")
    op.alter_column("deliveries", "next_attempt_at", nullable=False)
    for name in (
        "completed_at",
        "updated_at",
        "failure_reason",
        "attempts_in_budget",
        "attempts_total",
        "lease_expires_at",
        "lease_owner",
        "fence",
    ):
        op.drop_column("deliveries", name)


def _refuse_to_lose_history() -> None:
    """The older schema knows only pending deliveries.

    Making finished deliveries pending would send them again, and deleting them would lose history.
    """
    connection = op.get_bind()
    # Before counting, so that a worker cannot change anything in between.
    connection.execute(sa.text("LOCK TABLE deliveries, attempts IN ACCESS EXCLUSIVE MODE"))
    attempts, not_pending = connection.execute(
        sa.text(
            "SELECT (SELECT count(*) FROM attempts),"
            " (SELECT count(*) FROM deliveries WHERE status <> 'pending')"
        )
    ).one()
    if attempts or not_pending:
        raise CommandError(
            "Cannot downgrade to 0002, which stores only pending deliveries without attempts."
            f" Found {attempts} attempts and {not_pending} deliveries that are not pending."
            " Nothing was changed."
        )
