"""SQL for the state of the whole queue. Only the queue exporter uses it.

Each search looks once into the index for every active endpoint and stops at the cap. An exact count
reads the whole backlog, so it would cost most when the service is already in trouble. See PLAN.md
section 7.12.
"""

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import DateTime, bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession

# Counting stops here, so this value means "this many or more".
COUNT_CAP = 10_000

_NOW = bindparam("now", type_=DateTime(timezone=True))

# What could be sent now: of active endpoints, and not stopped by a disable. Endpoints at their
# limit count too, and those that wait for another encryption key.
COUNT_DUE = text("""
    SELECT count(*) FROM (
        SELECT 1 FROM endpoints e
        CROSS JOIN LATERAL (
            SELECT 1 FROM deliveries d
            WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
                AND d.status = 'pending' AND d.next_attempt_at <= :now
            ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
            LIMIT :cap
        ) waiting
        WHERE e.status = 'active'
        LIMIT :cap
    ) capped
""").bindparams(_NOW)

# Mostly retries that wait for their time.
COUNT_SCHEDULED = text("""
    SELECT count(*) FROM (
        SELECT 1 FROM endpoints e
        CROSS JOIN LATERAL (
            SELECT 1 FROM deliveries d
            WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
                AND d.status = 'pending' AND d.next_attempt_at > :now
            ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
            LIMIT :cap
        ) waiting
        WHERE e.status = 'active'
        LIMIT :cap
    ) capped
""").bindparams(_NOW)

OLDEST_DUE = text("""
    SELECT min(oldest.next_attempt_at) FROM endpoints e
    CROSS JOIN LATERAL (
        SELECT d.next_attempt_at FROM deliveries d
        WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
            AND d.status = 'pending' AND d.next_attempt_at <= :now
        ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
        LIMIT 1
    ) oldest
    WHERE e.status = 'active'
""").bindparams(_NOW)

# Needs no cap, because the send slots of all workers limit it.
COUNT_IN_FLIGHT = text("SELECT count(*) FROM deliveries WHERE status = 'in_flight'")


@dataclass(frozen=True)
class QueueState:
    due: int
    scheduled: int
    in_flight: int
    oldest_due_at: datetime | None


async def limit_statement_time(session: AsyncSession, seconds: float) -> None:
    """Until the end of the transaction. Postgres itself then ends a query that nobody awaits."""
    await session.execute(
        text("SELECT set_config('statement_timeout', :milliseconds, true)"),
        {"milliseconds": str(max(1, round(seconds * 1000)))},
    )


async def read_state(session: AsyncSession, now: datetime, cap: int = COUNT_CAP) -> QueueState:
    capped = {"now": now, "cap": cap}
    return QueueState(
        due=(await session.scalars(COUNT_DUE, capped)).one(),
        scheduled=(await session.scalars(COUNT_SCHEDULED, capped)).one(),
        in_flight=(await session.scalars(COUNT_IN_FLIGHT)).one(),
        oldest_due_at=(await session.scalars(OLDEST_DUE, {"now": now})).one(),
    )
