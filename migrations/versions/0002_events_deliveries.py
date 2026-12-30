"""Events and deliveries

Revision ID: 0002
Revises: 0001
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "events",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("customer_id", sa.Uuid(), nullable=False),
        sa.Column("idempotency_key", sa.Text(), nullable=False),
        sa.Column("payload", sa.LargeBinary(), nullable=False),
        sa.Column("payload_sha256", sa.LargeBinary(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id", name="pk_events"),
        sa.ForeignKeyConstraint(["customer_id"], ["customers.id"], name="fk_events_customers"),
        sa.UniqueConstraint(
            "customer_id", "idempotency_key", name="uq_events_customer_id_idempotency_key"
        ),
        sa.UniqueConstraint("customer_id", "id", name="uq_events_customer_id_id"),
        sa.CheckConstraint(
            "char_length(idempotency_key) BETWEEN 1 AND 255",
            name=op.f("ck_events_idempotency_key_length"),
        ),
        sa.CheckConstraint(
            "octet_length(payload_sha256) = 32", name=op.f("ck_events_payload_sha256_length")
        ),
    )
    op.create_table(
        "deliveries",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("customer_id", sa.Uuid(), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("endpoint_id", sa.Uuid(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id", name="pk_deliveries"),
        sa.ForeignKeyConstraint(
            ["customer_id", "event_id"],
            ["events.customer_id", "events.id"],
            name="fk_deliveries_events",
        ),
        sa.ForeignKeyConstraint(
            ["customer_id", "endpoint_id"],
            ["endpoints.customer_id", "endpoints.id"],
            name="fk_deliveries_endpoints",
        ),
        sa.UniqueConstraint("event_id", "endpoint_id", name="uq_deliveries_event_id_endpoint_id"),
        sa.CheckConstraint("status = 'pending'", name=op.f("ck_deliveries_status")),
    )


def downgrade() -> None:
    op.drop_table("deliveries")
    op.drop_table("events")
