"""Database tables."""

from datetime import datetime
from enum import StrEnum
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    LargeBinary,
    MetaData,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

MAX_NAME_LENGTH = 200
MAX_URL_LENGTH = 2048
MAX_IDEMPOTENCY_KEY_LENGTH = 255


class Base(DeclarativeBase):
    metadata = MetaData(
        naming_convention={
            "pk": "pk_%(table_name)s",
            "fk": "fk_%(table_name)s_%(referred_table_name)s",
            "uq": "uq_%(table_name)s_%(column_0_N_name)s",
            "ck": "ck_%(table_name)s_%(constraint_name)s",
            "ix": "ix_%(table_name)s_%(column_0_N_name)s",
        }
    )


class Customer(Base):
    __tablename__ = "customers"
    __table_args__ = (
        CheckConstraint(f"char_length(name) BETWEEN 1 AND {MAX_NAME_LENGTH}", name="name_length"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(Text)
    last_claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ApiKey(Base):
    __tablename__ = "api_keys"
    __table_args__ = (
        UniqueConstraint("key_hash"),
        CheckConstraint("octet_length(key_hash) = 32", name="key_hash_length"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    customer_id: Mapped[UUID] = mapped_column(ForeignKey("customers.id"))
    key_hash: Mapped[bytes] = mapped_column(LargeBinary)
    display_prefix: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Endpoint(Base):
    __tablename__ = "endpoints"
    __table_args__ = (
        UniqueConstraint("customer_id", "id"),
        CheckConstraint("status IN ('active', 'disabled')", name="status"),
        CheckConstraint(f"char_length(url) <= {MAX_URL_LENGTH}", name="url_length"),
        CheckConstraint("generation >= 0", name="generation"),
        Index(
            "ix_endpoints_customer_id_active",
            "customer_id",
            postgresql_where=text("status = 'active'"),
        ),
        Index("ix_endpoints_customer_id_created_at_id", "customer_id", "created_at", "id"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    customer_id: Mapped[UUID] = mapped_column(ForeignKey("customers.id"))
    url: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text)
    # Goes up at every disable. Deliveries of an older generation are never claimed again.
    generation: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))
    secret_ciphertext: Mapped[bytes] = mapped_column(LargeBinary)
    secret_key_id: Mapped[str] = mapped_column(Text)
    last_claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class Event(Base):
    __tablename__ = "events"
    __table_args__ = (
        UniqueConstraint("customer_id", "idempotency_key"),
        UniqueConstraint("customer_id", "id"),
        CheckConstraint(
            f"char_length(idempotency_key) BETWEEN 1 AND {MAX_IDEMPOTENCY_KEY_LENGTH}",
            name="idempotency_key_length",
        ),
        CheckConstraint("octet_length(payload_sha256) = 32", name="payload_sha256_length"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    customer_id: Mapped[UUID] = mapped_column(ForeignKey("customers.id"))
    idempotency_key: Mapped[str] = mapped_column(Text)
    # The exact request body. Not jsonb, which would change the bytes. See PLAN.md section 4.
    payload: Mapped[bytes] = mapped_column(LargeBinary)
    payload_sha256: Mapped[bytes] = mapped_column(LargeBinary)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class Delivery(Base):
    __tablename__ = "deliveries"
    __table_args__ = (
        # Both include the customer, so that a delivery can never join two customers.
        ForeignKeyConstraint(["customer_id", "event_id"], ["events.customer_id", "events.id"]),
        ForeignKeyConstraint(
            ["customer_id", "endpoint_id"], ["endpoints.customer_id", "endpoints.id"]
        ),
        UniqueConstraint("event_id", "endpoint_id"),
        CheckConstraint("status IN ('pending', 'in_flight', 'succeeded', 'failed')", name="status"),
        CheckConstraint(
            "(next_attempt_at IS NULL) = (status IN ('succeeded', 'failed'))",
            name="next_attempt_at",
        ),
        CheckConstraint(
            "(completed_at IS NOT NULL) = (status IN ('succeeded', 'failed'))",
            name="completed_at",
        ),
        CheckConstraint("(lease_owner IS NOT NULL) = (status = 'in_flight')", name="lease_owner"),
        CheckConstraint(
            "(lease_expires_at IS NOT NULL) = (status = 'in_flight')", name="lease_expires_at"
        ),
        CheckConstraint(
            "(failure_reason IS NOT NULL) = (status = 'failed') AND failure_reason IN"
            " ('attempts_exhausted', 'secret_error', 'gone', 'endpoint_disabled')",
            name="failure_reason",
        ),
        CheckConstraint(
            "fence >= 0 AND attempts_in_budget >= 0 AND attempts_in_budget <= attempts_total",
            name="counters",
        ),
        CheckConstraint("endpoint_generation >= 0", name="endpoint_generation"),
        Index(
            "ix_deliveries_endpoint_id_generation_next_attempt_at_pending",
            "endpoint_id",
            "endpoint_generation",
            "next_attempt_at",
            postgresql_where=text("status = 'pending'"),
        ),
        Index(
            "ix_deliveries_customer_id_completed_at_id_failed",
            "customer_id",
            "completed_at",
            "id",
            postgresql_where=text("status = 'failed'"),
        ),
        Index(
            "ix_deliveries_endpoint_id_completed_at_id_failed",
            "endpoint_id",
            "completed_at",
            "id",
            postgresql_where=text("status = 'failed'"),
        ),
        Index(
            "ix_deliveries_lease_expires_at_in_flight",
            "lease_expires_at",
            postgresql_where=text("status = 'in_flight'"),
        ),
        # For counting: the customer alone, or the customer and the endpoint.
        Index(
            "ix_deliveries_customer_id_endpoint_id_in_flight",
            "customer_id",
            "endpoint_id",
            postgresql_where=text("status = 'in_flight'"),
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    customer_id: Mapped[UUID]
    event_id: Mapped[UUID]
    endpoint_id: Mapped[UUID]
    # The generation of the endpoint when this was created or last replayed.
    endpoint_generation: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))
    status: Mapped[str] = mapped_column(Text)
    # Null exactly when the status is final. In flight, it is still the time when it became due.
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Goes up at every handover. A write that carries an old fence changes nothing.
    fence: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))
    lease_owner: Mapped[UUID | None]
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    attempts_total: Mapped[int] = mapped_column(server_default=text("0"))
    attempts_in_budget: Mapped[int] = mapped_column(server_default=text("0"))
    failure_reason: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("now()")
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ErrorType(StrEnum):
    """Why an attempt did not succeed. Not a CHECK constraint, so a new one needs no migration."""

    HTTP_STATUS = "http_status"
    TIMEOUT = "timeout"
    DNS_ERROR = "dns_error"
    CONNECT_ERROR = "connect_error"
    TLS_ERROR = "tls_error"
    CONNECTION_LOST = "connection_lost"
    INVALID_RESPONSE = "invalid_response"
    BLOCKED_ADDRESS = "blocked_address"
    BLOCKED_PORT = "blocked_port"
    BLOCKED_SCHEME = "blocked_scheme"
    SECRET_ERROR = "secret_error"
    WORKER_CRASH = "worker_crash"


class Attempt(Base):
    __tablename__ = "attempts"
    __table_args__ = (
        UniqueConstraint("delivery_id", "attempt_number"),
        CheckConstraint("attempt_number >= 1", name="attempt_number"),
        CheckConstraint(
            "outcome IN ('in_progress', 'succeeded', 'failed', 'crashed')", name="outcome"
        ),
        CheckConstraint("(finished_at IS NULL) = (outcome = 'in_progress')", name="finished_at"),
        CheckConstraint(
            "(duration_ms IS NOT NULL) = (outcome IN ('succeeded', 'failed'))", name="duration_ms"
        ),
        CheckConstraint(
            "(error_type IS NOT NULL) = (outcome IN ('failed', 'crashed'))", name="error_type"
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    delivery_id: Mapped[UUID] = mapped_column(ForeignKey("deliveries.id"))
    attempt_number: Mapped[int]
    outcome: Mapped[str] = mapped_column(Text)
    status_code: Mapped[int | None]
    duration_ms: Mapped[int | None]
    error_type: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
