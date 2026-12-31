"""SQL for deliveries. Every query is limited to one customer."""

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, insert, literal, select
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.models import Delivery, Endpoint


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
