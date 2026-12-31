"""Routes for deliveries."""

from uuid import UUID

from fastapi import APIRouter, status

from webhook_relay.api.dependencies import (
    AuthenticatedRoute,
    CustomerId,
    ServicesDep,
    documented_bearer,
)
from webhook_relay.api.schemas import (
    AttemptResponse,
    DeliveryDetailsResponse,
    DeliverySummaryResponse,
    ErrorResponse,
)
from webhook_relay.errors import NotFoundError
from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.services.deliveries import DeliveryInfo

router = APIRouter(
    prefix="/v1/deliveries",
    tags=["deliveries"],
    route_class=AuthenticatedRoute,
    dependencies=[documented_bearer],
    responses={code: {"model": ErrorResponse} for code in (401, 503)},
)


@router.get("/{delivery_id}", responses={404: {"model": ErrorResponse}})
async def get_delivery(
    delivery_id: str, customer_id: CustomerId, services: ServicesDep
) -> DeliveryDetailsResponse:
    """Read a delivery and its attempts, oldest first."""
    found = await services.deliveries.get(customer_id, _parse(delivery_id))
    return DeliveryDetailsResponse(
        **_to_summary(found.delivery).model_dump(),
        attempts=[
            AttemptResponse(
                number=attempt.number,
                outcome=attempt.outcome,
                status_code=attempt.status_code,
                error_type=attempt.error_type,
                duration_ms=attempt.duration_ms,
                started_at=attempt.started_at,
                finished_at=attempt.finished_at,
            )
            for attempt in found.attempts
        ],
    )


@router.post(
    "/{delivery_id}/replay",
    status_code=status.HTTP_202_ACCEPTED,
    responses={code: {"model": ErrorResponse} for code in (404, 409)},
)
async def replay_delivery(
    delivery_id: str, customer_id: CustomerId, services: ServicesDep
) -> DeliverySummaryResponse:
    """Deliver a failed delivery again, with a fresh number of attempts. The old ones stay visible.

    Returns `409` if the delivery is not `failed` or its endpoint is disabled.
    """
    return _to_summary(await services.replay.replay(customer_id, _parse(delivery_id)))


def _parse(delivery_id: str) -> UUID:
    parsed = parse_id(IdPrefix.DELIVERY, delivery_id)
    if parsed is None:
        raise NotFoundError("Delivery not found")
    return parsed


def _to_summary(delivery: DeliveryInfo) -> DeliverySummaryResponse:
    return DeliverySummaryResponse(
        id=format_id(IdPrefix.DELIVERY, delivery.id),
        event_id=format_id(IdPrefix.EVENT, delivery.event_id),
        endpoint_id=format_id(IdPrefix.ENDPOINT, delivery.endpoint_id),
        status=delivery.status,
        next_attempt_at=delivery.next_attempt_at,
        failure_reason=delivery.failure_reason,
        created_at=delivery.created_at,
        updated_at=delivery.updated_at,
        completed_at=delivery.completed_at,
    )
