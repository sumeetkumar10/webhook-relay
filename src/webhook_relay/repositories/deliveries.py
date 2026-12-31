"""SQL for deliveries. Every query is limited to one customer."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    ColumnElement,
    exists,
    func,
    insert,
    literal,
    literal_column,
    or_,
    select,
    tuple_,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.models import Delivery, Endpoint
from webhook_relay.repositories.position import Position

# Part of the SQL text and never parameters, or Postgres may not use the partial indexes.
FAILED: ColumnElement[str] = literal_column("'failed'")
PENDING: ColumnElement[str] = literal_column("'pending'")


async def fan_out(session: AsyncSession, customer_id: UUID, event_id: UUID, now: datetime) -> int:
    """Create a due delivery for each active endpoint of the customer. Returns how many."""
    due = literal(now, Delivery.created_at.type)
    active_endpoints = select(
        func.gen_random_uuid(),
        Endpoint.customer_id,
        literal(event_id),
        Endpoint.id,
        Endpoint.generation,
        literal("pending"),
        due,
        due,
        due,
    ).where(Endpoint.customer_id == customer_id, Endpoint.status == "active")
    query = (
        insert(Delivery)
        .from_select(
            [
                Delivery.id,
                Delivery.customer_id,
                Delivery.event_id,
                Delivery.endpoint_id,
                Delivery.endpoint_generation,
                Delivery.status,
                Delivery.next_attempt_at,
                Delivery.created_at,
                Delivery.updated_at,
            ],
            active_endpoints,
        )
        .returning(Delivery.id)
    )
    return len((await session.scalars(query)).all())


async def list_for_event(
    session: AsyncSession, customer_id: UUID, event_id: UUID
) -> Sequence[Delivery]:
    query = (
        select(Delivery)
        .where(Delivery.customer_id == customer_id, Delivery.event_id == event_id)
        .order_by(Delivery.id)
    )
    return (await session.scalars(query)).all()


async def find(session: AsyncSession, customer_id: UUID, delivery_id: UUID) -> Delivery | None:
    query = select(Delivery).where(Delivery.customer_id == customer_id, Delivery.id == delivery_id)
    return (await session.scalars(query)).one_or_none()


async def list_failed(
    session: AsyncSession,
    customer_id: UUID,
    *,
    endpoint_id: UUID | None,
    after: Position | None,
    limit: int,
) -> Sequence[Delivery]:
    """The newest failure first. "After" means further down the list, so older."""
    conditions = [Delivery.customer_id == customer_id, Delivery.status == FAILED]
    if endpoint_id is not None:
        conditions.append(Delivery.endpoint_id == endpoint_id)
    if after is not None:
        conditions.append(tuple_(Delivery.completed_at, Delivery.id) < after.as_tuple())
    query = (
        select(Delivery)
        .where(*conditions)
        .order_by(Delivery.completed_at.desc(), Delivery.id.desc())
        .limit(limit)
    )
    return (await session.scalars(query)).all()


async def find_endpoint_id(
    session: AsyncSession, customer_id: UUID, delivery_id: UUID
) -> UUID | None:
    query = select(Delivery.endpoint_id).where(
        Delivery.customer_id == customer_id, Delivery.id == delivery_id
    )
    found: UUID | None = await session.scalar(query)
    return found


async def replay(
    session: AsyncSession, customer_id: UUID, delivery_id: UUID, generation: int, now: datetime
) -> bool:
    """Make a failed delivery due again. Returns False if it is not failed.

    The caller must have locked the endpoint and seen that it is active.
    """
    query = (
        update(Delivery)
        .where(
            Delivery.customer_id == customer_id,
            Delivery.id == delivery_id,
            Delivery.status == FAILED,
        )
        .values(_replayed(generation, now))
        .returning(Delivery.id)
        .execution_options(synchronize_session=False)
    )
    return await session.scalar(query) is not None


@dataclass(frozen=True)
class FailedDeliveries:
    """The failed deliveries of one endpoint that a bulk replay is about.

    The endpoint must belong to the customer. The caller checks that when it locks the endpoint.
    """

    endpoint_id: UUID
    # What fails after this is left alone, so that one call never replays a delivery twice.
    failed_until: datetime
    failure_reason: str | None

    def conditions(self) -> list[ColumnElement[bool]]:
        found = [
            Delivery.endpoint_id == self.endpoint_id,
            Delivery.status == FAILED,
            Delivery.completed_at <= self.failed_until,
        ]
        if self.failure_reason is not None:
            found.append(Delivery.failure_reason == self.failure_reason)
        return found


async def replay_batch(
    session: AsyncSession,
    failed: FailedDeliveries,
    *,
    after: Position | None,
    limit: int,
    generation: int,
    now: datetime,
) -> list[Position]:
    """Make the oldest failed deliveries due again, starting behind the previous batch.

    The caller must have locked the endpoint and seen that it is active.
    """
    place = tuple_(Delivery.completed_at, Delivery.id)
    chosen = (
        select(Delivery.id, Delivery.completed_at)
        .where(*failed.conditions(), *([] if after is None else [place > after.as_tuple()]))
        .order_by(Delivery.completed_at, Delivery.id)
        .limit(limit)
        .with_for_update()
        .cte("chosen")
    )
    query = (
        update(Delivery)
        .where(Delivery.id == chosen.c.id)
        .values(_replayed(generation, now))
        .returning(chosen.c.completed_at, Delivery.id)
        .execution_options(synchronize_session=False)
    )
    return sorted(Position(*row) for row in await session.execute(query))


async def has_more_to_replay(
    session: AsyncSession, failed: FailedDeliveries, generation: int
) -> bool:
    """Also true while deliveries that a disable has stopped are not marked as failed yet."""
    query = select(exists().where(*failed.conditions()))
    if failed.failure_reason in (None, "endpoint_disabled"):
        being_stopped = exists().where(
            Delivery.endpoint_id == failed.endpoint_id,
            Delivery.status == PENDING,
            Delivery.endpoint_generation < generation,
        )
        query = select(or_(exists().where(*failed.conditions()), being_stopped))
    return (await session.scalars(query)).one()


def _replayed(generation: int, now: datetime) -> dict[str, object]:
    """A fresh budget. The attempts so far stay, and their numbering goes on."""
    return {
        "status": "pending",
        "fence": Delivery.fence + 1,
        "endpoint_generation": generation,
        "attempts_in_budget": 0,
        "next_attempt_at": now,
        "failure_reason": None,
        "completed_at": None,
        "updated_at": now,
    }
