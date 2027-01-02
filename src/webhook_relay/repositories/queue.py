"""SQL for claiming deliveries and for everything that ends a claim.

Written by hand, because the plans matter here. The status is always part of the text and never a
parameter: with a parameter, Postgres may choose a plan that cannot use the partial indexes.

A delivery can be claimed only while its endpoint is active and both have the same generation. See
PLAN.md section 7.9.

Everything that is in flight counts towards the limits, whatever its generation, lease or worker.
Only a claim raises these counts, and a claim locks the customer first. So a count that runs after
the locks can be too high for a moment, but never too low. See PLAN.md section 7.10.

These are the only queries that are not limited to one customer. Locks are taken in the order
customer, endpoint, delivery.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import BigInteger, DateTime, Text, TextClause, Uuid, bindparam, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.types import TypeEngine

SWEEP_BATCH = 100
STOP_BATCH = 500


@dataclass(frozen=True)
class InFlightLimits:
    """How many deliveries may be in flight at once, for each endpoint and for each customer."""

    endpoint: int
    customer: int


@dataclass(frozen=True)
class LockedEndpoint:
    id: UUID
    url: str = field(repr=False)
    secret_ciphertext: bytes = field(repr=False)
    secret_key_id: str
    generation: int


@dataclass(frozen=True)
class ClaimedRow:
    id: UUID
    event_id: UUID
    fence: int
    attempt_number: int
    attempt_in_budget: int
    due_at: datetime
    created_at: datetime
    payload: bytes = field(repr=False)


@dataclass(frozen=True)
class Claim:
    """Names one claim of one delivery. Every write after it must match the fence."""

    delivery_id: UUID
    fence: int
    attempt_number: int
    # Counts since the last replay. It cannot change while the fence is current.
    attempt_in_budget: int


@dataclass(frozen=True)
class ExpiredClaim:
    delivery_id: UUID
    fence: int
    attempt_in_budget: int


@dataclass(frozen=True)
class Reclaimed:
    delivery_id: UUID
    status: str


def _sql(statement: str) -> TextClause:
    """Give parameters the types of their columns, because the driver would guess wrong ones."""
    clause = text(statement)
    # Any, because each column type stands for another Python type.
    types: dict[str, TypeEngine[Any]] = {
        "now": DateTime(timezone=True),
        "lease_expires_at": DateTime(timezone=True),
        "retry_at": DateTime(timezone=True),
        "fence": BigInteger(),
        "generation": BigInteger(),
        "endpoint_limit": BigInteger(),
        "customer_limit": BigInteger(),
        "failure_reason": Text(),
        "error_type": Text(),
        "ids": ARRAY(Uuid()),
        "fences": ARRAY(BigInteger()),
        "retry_times": ARRAY(DateTime(timezone=True)),
    }
    names = clause.compile().params
    return clause.bindparams(*(bindparam(name, type_=types[name]) for name in names & types.keys()))


# LATERAL with LIMIT makes Postgres look once into the index for each active endpoint. With a plain
# EXISTS it reads all pending deliveries, which gets slower as the backlog grows. The ORDER BY
# changes no result, but without it Postgres may read the whole table instead of the index.
#
# Customers and endpoints that look full are skipped, so that they use up no turn. Another worker
# may claim between this look and the lock, so only the counts after the locks decide.
LOCK_NEXT_CUSTOMER = _sql("""
    SELECT c.id FROM customers c
    WHERE (
        SELECT count(*) FROM deliveries f
        WHERE f.customer_id = c.id AND f.status = 'in_flight'
    ) < :customer_limit
    AND EXISTS (
        SELECT 1 FROM endpoints e
        CROSS JOIN LATERAL (
            SELECT 1 FROM deliveries d
            WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
                AND d.status = 'pending' AND d.next_attempt_at <= :now
            ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
            LIMIT 1
        ) due
        WHERE e.customer_id = c.id AND e.status = 'active' AND e.secret_key_id = :key_id
            AND (
                SELECT count(*) FROM deliveries f
                WHERE f.customer_id = e.customer_id AND f.endpoint_id = e.id
                    AND f.status = 'in_flight'
            ) < :endpoint_limit
    )
    ORDER BY c.last_claimed_at ASC NULLS FIRST, c.id ASC
    LIMIT 1
    FOR NO KEY UPDATE OF c SKIP LOCKED
""")

LOCK_NEXT_ENDPOINT = _sql("""
    SELECT e.id, e.url, e.secret_ciphertext, e.secret_key_id, e.generation FROM endpoints e
    CROSS JOIN LATERAL (
        SELECT 1 FROM deliveries d
        WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
            AND d.status = 'pending' AND d.next_attempt_at <= :now
        ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
        LIMIT 1
    ) due
    WHERE e.customer_id = :customer_id AND e.status = 'active' AND e.secret_key_id = :key_id
        AND (
            SELECT count(*) FROM deliveries f
            WHERE f.customer_id = e.customer_id AND f.endpoint_id = e.id AND f.status = 'in_flight'
        ) < :endpoint_limit
    ORDER BY e.last_claimed_at ASC NULLS FIRST, e.id ASC
    LIMIT 1
    FOR NO KEY UPDATE OF e SKIP LOCKED
""")

COUNT_ENDPOINT_IN_FLIGHT = _sql("""
    SELECT count(*) FROM deliveries
    WHERE customer_id = :customer_id AND endpoint_id = :endpoint_id AND status = 'in_flight'
""")

COUNT_CUSTOMER_IN_FLIGHT = _sql("""
    SELECT count(*) FROM deliveries
    WHERE customer_id = :customer_id AND status = 'in_flight'
""")

CLAIM_DUE = _sql("""
    WITH due AS MATERIALIZED (
        SELECT id FROM deliveries
        WHERE endpoint_id = :endpoint_id AND endpoint_generation = :generation
            AND status = 'pending' AND next_attempt_at <= :now
        ORDER BY next_attempt_at
        LIMIT :limit
        FOR UPDATE SKIP LOCKED
    )
    UPDATE deliveries d
    SET status = 'in_flight', fence = d.fence + 1,
        lease_owner = :worker_id, lease_expires_at = :lease_expires_at,
        attempts_total = d.attempts_total + 1, attempts_in_budget = d.attempts_in_budget + 1,
        updated_at = :now
    FROM due, events ev
    WHERE d.id = due.id AND ev.id = d.event_id
    RETURNING d.id, d.event_id, d.fence, d.attempts_total, d.attempts_in_budget,
        d.next_attempt_at, d.created_at, ev.payload
""")

START_ATTEMPT = _sql("""
    INSERT INTO attempts (id, delivery_id, attempt_number, outcome, started_at)
    VALUES (gen_random_uuid(), :delivery_id, :attempt_number, 'in_progress', :now)
""")

FINISH_DELIVERY = _sql("""
    UPDATE deliveries
    SET status = :status, failure_reason = :failure_reason,
        next_attempt_at = NULL, lease_owner = NULL, lease_expires_at = NULL,
        completed_at = :now, updated_at = :now
    WHERE id = :delivery_id AND status = 'in_flight' AND fence = :fence
    RETURNING id
""")

RETRY_DELIVERY = _sql("""
    UPDATE deliveries
    SET status = 'pending', next_attempt_at = :retry_at, lease_owner = NULL,
        lease_expires_at = NULL, updated_at = :now
    WHERE id = :delivery_id AND status = 'in_flight' AND fence = :fence
    RETURNING id
""")

FINISH_ATTEMPT = _sql("""
    UPDATE attempts
    SET outcome = :outcome, status_code = :status_code, error_type = :error_type,
        duration_ms = :duration_ms, finished_at = :now
    WHERE delivery_id = :delivery_id AND attempt_number = :attempt_number
        AND outcome = 'in_progress'
""")

RELEASE_DELIVERY = _sql("""
    UPDATE deliveries
    SET status = 'pending', fence = fence + 1, lease_owner = NULL, lease_expires_at = NULL,
        attempts_total = attempts_total - 1, attempts_in_budget = attempts_in_budget - 1,
        updated_at = :now
    WHERE id = :delivery_id AND status = 'in_flight' AND fence = :fence
    RETURNING id
""")

REMOVE_ATTEMPT = _sql("""
    DELETE FROM attempts
    WHERE delivery_id = :delivery_id AND attempt_number = :attempt_number
        AND outcome = 'in_progress'
""")

LOCK_EXPIRED = _sql("""
    SELECT id, fence, attempts_in_budget FROM deliveries
    WHERE status = 'in_flight' AND lease_expires_at <= :now
    ORDER BY lease_expires_at
    LIMIT :limit
    FOR UPDATE SKIP LOCKED
""")

# Each delivery has its own retry time. It is null for those that have no attempts left.
RECLAIM = _sql("""
    WITH expired AS (
        SELECT * FROM unnest(:ids, :fences, :retry_times) AS t (id, fence, retry_at)
    ),
    reclaimed AS (
        UPDATE deliveries d
        SET fence = d.fence + 1, lease_owner = NULL, lease_expires_at = NULL, updated_at = :now,
            status = CASE WHEN x.retry_at IS NULL THEN 'failed' ELSE 'pending' END,
            next_attempt_at = x.retry_at,
            failure_reason = CASE WHEN x.retry_at IS NULL THEN 'attempts_exhausted' END,
            completed_at = CASE WHEN x.retry_at IS NULL THEN CAST(:now AS timestamptz) END
        FROM expired x
        WHERE d.id = x.id AND d.status = 'in_flight' AND d.fence = x.fence
        RETURNING d.id, d.attempts_total, d.status
    )
    UPDATE attempts a
    SET outcome = 'crashed', error_type = 'worker_crash', finished_at = :now
    FROM reclaimed r
    WHERE a.delivery_id = r.id AND a.attempt_number = r.attempts_total
        AND a.outcome = 'in_progress'
    RETURNING r.id, r.status
""")

# Deliveries of an older generation: their endpoint was disabled after they were created or last
# replayed. No lock on the endpoint is needed, because its generation only goes up. The ORDER BY is
# there for the same reason as above.
STOP_STALE = _sql("""
    WITH stale AS MATERIALIZED (
        SELECT waiting.id FROM endpoints e
        CROSS JOIN LATERAL (
            SELECT d.id FROM deliveries d
            WHERE d.endpoint_id = e.id AND d.endpoint_generation < e.generation
                AND d.status = 'pending'
            ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
        ) waiting
        WHERE e.generation > 0
        LIMIT :limit
    )
    UPDATE deliveries d
    SET status = 'failed', failure_reason = 'endpoint_disabled', fence = d.fence + 1,
        next_attempt_at = NULL, completed_at = :now, updated_at = :now
    FROM stale
    WHERE d.id = stale.id
    RETURNING d.id
""")

COUNT_ENDPOINTS_WITH_OTHER_KEY = _sql("""
    SELECT count(*) FROM endpoints e
    CROSS JOIN LATERAL (
        SELECT 1 FROM deliveries d
        WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
            AND d.status = 'pending' AND d.next_attempt_at <= :now
        ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
        LIMIT 1
    ) due
    WHERE e.status = 'active' AND e.secret_key_id <> :key_id
""")


async def lock_next_customer(
    session: AsyncSession, key_id: str, limits: InFlightLimits, now: datetime
) -> UUID | None:
    """Lock the customer whose turn it is, skipping full ones and those that are locked."""
    parameters = {
        "key_id": key_id,
        "endpoint_limit": limits.endpoint,
        "customer_limit": limits.customer,
        "now": now,
    }
    found: UUID | None = await session.scalar(LOCK_NEXT_CUSTOMER, parameters)
    return found


async def lock_next_endpoint(
    session: AsyncSession, customer_id: UUID, key_id: str, limits: InFlightLimits, now: datetime
) -> LockedEndpoint | None:
    parameters = {
        "customer_id": customer_id,
        "key_id": key_id,
        "endpoint_limit": limits.endpoint,
        "now": now,
    }
    row = (await session.execute(LOCK_NEXT_ENDPOINT, parameters)).one_or_none()
    return LockedEndpoint(*row) if row else None


async def count_endpoint_in_flight(
    session: AsyncSession, customer_id: UUID, endpoint_id: UUID
) -> int:
    parameters = {"customer_id": customer_id, "endpoint_id": endpoint_id}
    count: int = (await session.scalars(COUNT_ENDPOINT_IN_FLIGHT, parameters)).one()
    return count


async def count_customer_in_flight(session: AsyncSession, customer_id: UUID) -> int:
    parameters = {"customer_id": customer_id}
    count: int = (await session.scalars(COUNT_CUSTOMER_IN_FLIGHT, parameters)).one()
    return count


async def claim_due(
    session: AsyncSession,
    endpoint: LockedEndpoint,
    *,
    limit: int,
    worker_id: UUID,
    now: datetime,
    lease_expires_at: datetime,
) -> list[ClaimedRow]:
    """Claim the oldest due deliveries of a locked endpoint and start an attempt for each."""
    result = await session.execute(
        CLAIM_DUE,
        {
            "endpoint_id": endpoint.id,
            "generation": endpoint.generation,
            "limit": limit,
            "worker_id": worker_id,
            "now": now,
            "lease_expires_at": lease_expires_at,
        },
    )
    claimed = [ClaimedRow(*row) for row in result]
    if claimed:
        await session.execute(
            START_ATTEMPT,
            [
                {"delivery_id": row.id, "attempt_number": row.attempt_number, "now": now}
                for row in claimed
            ],
        )
    return claimed


async def pass_turn(
    session: AsyncSession, customer_id: UUID, endpoint_id: UUID | None, now: datetime
) -> None:
    """Send the locked customer, and the endpoint if one was locked, to the back of the queue."""
    if endpoint_id is not None:
        await session.execute(
            _sql("UPDATE endpoints SET last_claimed_at = :now WHERE id = :id"),
            {"now": now, "id": endpoint_id},
        )
    await session.execute(
        _sql("UPDATE customers SET last_claimed_at = :now WHERE id = :id"),
        {"now": now, "id": customer_id},
    )


async def finish(
    session: AsyncSession,
    claim: Claim,
    *,
    failure_reason: str | None,
    retry_at: datetime | None,
    status_code: int | None,
    error_type: str | None,
    duration_ms: int,
    now: datetime,
) -> bool:
    """Record the result of an attempt. Returns False if the claim is no longer the current one.

    A failed attempt has either a time for the next one or a reason why there is none.
    """
    outcome = "succeeded" if error_type is None else "failed"
    current = {"delivery_id": claim.delivery_id, "fence": claim.fence, "now": now}
    if retry_at is not None:
        written = await session.scalar(RETRY_DELIVERY, {**current, "retry_at": retry_at})
    else:
        written = await session.scalar(
            FINISH_DELIVERY, {**current, "status": outcome, "failure_reason": failure_reason}
        )
    if written is None:
        return False
    await session.execute(
        FINISH_ATTEMPT,
        {
            "delivery_id": claim.delivery_id,
            "attempt_number": claim.attempt_number,
            "outcome": outcome,
            "status_code": status_code,
            "error_type": error_type,
            "duration_ms": duration_ms,
            "now": now,
        },
    )
    return True


async def release(session: AsyncSession, claim: Claim, now: datetime) -> bool:
    """Undo a claim that sent nothing. Returns False if it is no longer the current one."""
    written = await session.scalar(
        RELEASE_DELIVERY, {"delivery_id": claim.delivery_id, "fence": claim.fence, "now": now}
    )
    if written is None:
        return False
    await session.execute(
        REMOVE_ATTEMPT, {"delivery_id": claim.delivery_id, "attempt_number": claim.attempt_number}
    )
    return True


async def lock_expired(session: AsyncSession, now: datetime) -> list[ExpiredClaim]:
    """Lock one batch of claims whose lease has expired."""
    found = await session.execute(LOCK_EXPIRED, {"limit": SWEEP_BATCH, "now": now})
    return [ExpiredClaim(*row) for row in found]


async def reclaim(
    session: AsyncSession,
    expired: Sequence[ExpiredClaim],
    retry_times: Sequence[datetime | None],
    now: datetime,
) -> Sequence[Reclaimed]:
    """End these claims. Without a retry time, the delivery has failed."""
    parameters = {
        "ids": [claim.delivery_id for claim in expired],
        "fences": [claim.fence for claim in expired],
        "retry_times": list(retry_times),
        "now": now,
    }
    return [Reclaimed(*row) for row in await session.execute(RECLAIM, parameters)]


async def stop_stale(session: AsyncSession, now: datetime) -> Sequence[UUID]:
    """Fail one batch of waiting deliveries whose endpoint was disabled since."""
    return (await session.scalars(STOP_STALE, {"limit": STOP_BATCH, "now": now})).all()


async def count_endpoints_with_other_key(session: AsyncSession, key_id: str, now: datetime) -> int:
    """Active endpoints with due deliveries whose secret was encrypted with another key."""
    parameters = {"key_id": key_id, "now": now}
    count: int = (await session.scalars(COUNT_ENDPOINTS_WITH_OTHER_KEY, parameters)).one()
    return count
