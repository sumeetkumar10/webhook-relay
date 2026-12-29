"""SQL for events. Every query is limited to one customer."""

from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.models import Delivery, Event


@dataclass(frozen=True)
class StoredEvent:
    """What a repeated request needs to know about the original event."""

    id: UUID
    created_at: datetime
    payload_sha256: bytes = field(repr=False)
    delivery_count: int


async def insert_if_key_is_new(
    session: AsyncSession,
    *,
    event_id: UUID,
    customer_id: UUID,
    idempotency_key: str,
    payload: bytes,
    payload_sha256: bytes,
    now: datetime,
) -> bool:
    """Insert the event. Returns False if the customer already used the key.

    If another open transaction holds the same key, Postgres waits for it to end.
    """
    query = (
        insert(Event)
        .values(
            id=event_id,
            customer_id=customer_id,
            idempotency_key=idempotency_key,
            payload=payload,
            payload_sha256=payload_sha256,
            created_at=now,
        )
        .on_conflict_do_nothing(index_elements=[Event.customer_id, Event.idempotency_key])
        .returning(Event.id)
    )
    return await session.scalar(query) is not None


async def find_by_key(
    session: AsyncSession, customer_id: UUID, idempotency_key: str
) -> StoredEvent | None:
    delivery_count = (
        select(func.count())
        .select_from(Delivery)
        .where(Delivery.event_id == Event.id)
        .scalar_subquery()
    )
    query = select(Event.id, Event.created_at, Event.payload_sha256, delivery_count).where(
        Event.customer_id == customer_id, Event.idempotency_key == idempotency_key
    )
    row = (await session.execute(query)).one_or_none()
    return StoredEvent(*row) if row else None


async def find_created_at(
    session: AsyncSession, customer_id: UUID, event_id: UUID
) -> datetime | None:
    """When the event was accepted, or None if the customer has no such event."""
    query = select(Event.created_at).where(Event.customer_id == customer_id, Event.id == event_id)
    created_at: datetime | None = await session.scalar(query)
    return created_at
