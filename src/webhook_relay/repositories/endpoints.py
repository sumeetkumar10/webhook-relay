"""SQL for endpoints. Every query is limited to one customer."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select, tuple_, update
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.models import Endpoint
from webhook_relay.repositories.position import Position


@dataclass(frozen=True)
class EndpointState:
    status: str
    generation: int


def add(session: AsyncSession, endpoint: Endpoint) -> None:
    session.add(endpoint)


async def count_active(session: AsyncSession, customer_id: UUID) -> int:
    query = (
        select(func.count())
        .select_from(Endpoint)
        .where(Endpoint.customer_id == customer_id, Endpoint.status == "active")
    )
    return (await session.scalars(query)).one()


async def list_for_customer(
    session: AsyncSession, customer_id: UUID, *, after: Position | None, limit: int
) -> Sequence[Endpoint]:
    """The oldest first, so that new ones come at the end."""
    place = tuple_(Endpoint.created_at, Endpoint.id)
    query = (
        select(Endpoint)
        .where(
            Endpoint.customer_id == customer_id,
            *([] if after is None else [place > after.as_tuple()]),
        )
        .order_by(Endpoint.created_at, Endpoint.id)
        .limit(limit)
    )
    return (await session.scalars(query)).all()


async def find(session: AsyncSession, customer_id: UUID, endpoint_id: UUID) -> Endpoint | None:
    query = select(Endpoint).where(Endpoint.customer_id == customer_id, Endpoint.id == endpoint_id)
    return (await session.scalars(query)).one_or_none()


async def lock(session: AsyncSession, customer_id: UUID, endpoint_id: UUID) -> EndpointState | None:
    """Lock the endpoint until the transaction ends, so that nobody can claim for it or disable it.

    NO KEY UPDATE, because a plain FOR UPDATE would block new events.
    """
    query = (
        select(Endpoint.status, Endpoint.generation)
        .where(Endpoint.customer_id == customer_id, Endpoint.id == endpoint_id)
        .with_for_update(key_share=True)
    )
    row = (await session.execute(query)).one_or_none()
    return EndpointState(*row) if row else None


async def disable(
    session: AsyncSession, customer_id: UUID, endpoint_id: UUID, now: datetime
) -> None:
    """The caller must have locked the endpoint and seen that it is active.

    The new generation is what stops the deliveries that are waiting now, however many there are.
    """
    await session.execute(
        update(Endpoint)
        .where(Endpoint.customer_id == customer_id, Endpoint.id == endpoint_id)
        .values(status="disabled", generation=Endpoint.generation + 1, updated_at=now)
    )


async def enable(
    session: AsyncSession, customer_id: UUID, endpoint_id: UUID, now: datetime
) -> None:
    """The caller must have locked the customer and the endpoint, and checked the limit."""
    await session.execute(
        update(Endpoint)
        .where(Endpoint.customer_id == customer_id, Endpoint.id == endpoint_id)
        .values(status="active", updated_at=now)
    )
