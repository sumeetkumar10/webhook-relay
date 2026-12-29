"""Accepts and reads events."""

import hashlib
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, cast
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.clock import Clock
from webhook_relay.database import Database
from webhook_relay.errors import IdempotencyKeyReusedError, NotFoundError
from webhook_relay.models import Delivery
from webhook_relay.payload import check_payload
from webhook_relay.repositories import deliveries, events

type DeliveryStatus = Literal["pending"]


@dataclass(frozen=True)
class AcceptedEvent:
    id: UUID
    created_at: datetime
    delivery_count: int
    # True if an earlier request with the same key and bytes created the event.
    replayed: bool


@dataclass(frozen=True)
class DeliveryInfo:
    id: UUID
    endpoint_id: UUID
    status: DeliveryStatus
    next_attempt_at: datetime
    created_at: datetime


@dataclass(frozen=True)
class EventInfo:
    """An event without its payload."""

    id: UUID
    created_at: datetime
    deliveries: list[DeliveryInfo]


class EventService:
    def __init__(self, database: Database, clock: Clock) -> None:
        self._database = database
        self._clock = clock

    async def accept(
        self, customer_id: UUID, idempotency_key: str, payload: bytes
    ) -> AcceptedEvent:
        """Store the event and its deliveries together, or find the event of an earlier request.

        After a DatabaseUnavailableError the event may or may not be stored. Calling again with the
        same key and bytes is safe and settles it.
        """
        check_payload(payload)
        payload_sha256 = hashlib.sha256(payload).digest()
        event_id = uuid4()
        now = self._clock.now()

        async def store(session: AsyncSession) -> AcceptedEvent:
            is_new = await events.insert_if_key_is_new(
                session,
                event_id=event_id,
                customer_id=customer_id,
                idempotency_key=idempotency_key,
                payload=payload,
                payload_sha256=payload_sha256,
                now=now,
            )
            if is_new:
                delivery_count = await deliveries.fan_out(session, customer_id, event_id, now)
                return AcceptedEvent(event_id, now, delivery_count, replayed=False)
            # A separate statement, so that it sees what the other request committed meanwhile.
            original = await events.find_by_key(session, customer_id, idempotency_key)
            if original is None:
                raise RuntimeError("An event disappeared, although events are never deleted")
            if original.payload_sha256 != payload_sha256:
                raise IdempotencyKeyReusedError(
                    "This idempotency key was already used with a different body"
                )
            return AcceptedEvent(
                original.id, original.created_at, original.delivery_count, replayed=True
            )

        return await self._database.transaction(store)

    async def get(self, customer_id: UUID, event_id: UUID) -> EventInfo:
        async def read(session: AsyncSession) -> EventInfo:
            created_at = await events.find_created_at(session, customer_id, event_id)
            if created_at is None:
                raise NotFoundError("Event not found")
            found = await deliveries.list_for_event(session, customer_id, event_id)
            return EventInfo(event_id, created_at, [_to_info(delivery) for delivery in found])

        return await self._database.transaction(read)


def _to_info(delivery: Delivery) -> DeliveryInfo:
    return DeliveryInfo(
        id=delivery.id,
        endpoint_id=delivery.endpoint_id,
        # A CHECK constraint allows only this value.
        status=cast(DeliveryStatus, delivery.status),
        next_attempt_at=delivery.next_attempt_at,
        created_at=delivery.created_at,
    )
