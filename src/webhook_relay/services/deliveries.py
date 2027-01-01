"""Reads deliveries with their attempts."""

from dataclasses import dataclass
from datetime import datetime
from typing import Literal, cast, get_args
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.database import Database
from webhook_relay.errors import NotFoundError
from webhook_relay.models import Attempt, Delivery
from webhook_relay.repositories import attempts, deliveries, endpoints
from webhook_relay.repositories.position import Page, Position

type DeliveryStatus = Literal["pending", "in_flight", "succeeded", "failed"]
type FailureReason = Literal["attempts_exhausted", "secret_error", "gone", "endpoint_disabled"]
type AttemptOutcome = Literal["in_progress", "succeeded", "failed", "crashed"]


@dataclass(frozen=True)
class DeliveryInfo:
    id: UUID
    event_id: UUID
    endpoint_id: UUID
    status: DeliveryStatus
    next_attempt_at: datetime | None
    failure_reason: FailureReason | None
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None


@dataclass(frozen=True)
class AttemptInfo:
    number: int
    outcome: AttemptOutcome
    status_code: int | None
    error_type: str | None
    duration_ms: int | None
    started_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class DeliveryDetails:
    delivery: DeliveryInfo
    attempts: list[AttemptInfo]


class DeliveryService:
    def __init__(self, database: Database) -> None:
        self._database = database

    async def get(self, customer_id: UUID, delivery_id: UUID) -> DeliveryDetails:
        async def read(session: AsyncSession) -> DeliveryDetails:
            delivery = await deliveries.find(session, customer_id, delivery_id)
            if delivery is None:
                raise NotFoundError("Delivery not found")
            found = await attempts.list_for_delivery(session, delivery_id)
            return DeliveryDetails(to_info(delivery), [_to_attempt_info(row) for row in found])

        return await self._database.transaction(read)

    async def list_failed(
        self,
        customer_id: UUID,
        *,
        endpoint_id: UUID | None,
        after: Position | None,
        limit: int,
    ) -> Page[DeliveryInfo]:
        """The newest failure first. Raises NotFoundError if the customer has no such endpoint."""

        async def read(session: AsyncSession) -> Page[DeliveryInfo]:
            if (
                endpoint_id is not None
                and await endpoints.find(session, customer_id, endpoint_id) is None
            ):
                raise NotFoundError("Endpoint not found")
            found = await deliveries.list_failed(
                session, customer_id, endpoint_id=endpoint_id, after=after, limit=limit + 1
            )
            items = [to_info(delivery) for delivery in found[:limit]]
            last = found[limit - 1] if len(found) > limit else None
            if last is None or last.completed_at is None:  # it is never null for failed ones
                return Page(items, None)
            return Page(items, Position(last.completed_at, last.id))

        return await self._database.transaction(read)


def parse_failure_reason(text: str) -> FailureReason | None:
    """Return the reason, or None if there is no such reason."""
    known: tuple[FailureReason, ...] = get_args(FailureReason.__value__)
    return next((reason for reason in known if reason == text), None)


def to_info(delivery: Delivery) -> DeliveryInfo:
    return DeliveryInfo(
        id=delivery.id,
        event_id=delivery.event_id,
        endpoint_id=delivery.endpoint_id,
        # CHECK constraints allow only these values, here and below.
        status=cast(DeliveryStatus, delivery.status),
        next_attempt_at=delivery.next_attempt_at,
        failure_reason=cast(FailureReason | None, delivery.failure_reason),
        created_at=delivery.created_at,
        updated_at=delivery.updated_at,
        completed_at=delivery.completed_at,
    )


def _to_attempt_info(attempt: Attempt) -> AttemptInfo:
    return AttemptInfo(
        number=attempt.attempt_number,
        outcome=cast(AttemptOutcome, attempt.outcome),
        status_code=attempt.status_code,
        error_type=attempt.error_type,
        duration_ms=attempt.duration_ms,
        started_at=attempt.started_at,
        finished_at=attempt.finished_at,
    )
