"""Routes for deliveries."""

from fastapi import APIRouter

from webhook_relay.api.dependencies import (
    AuthenticatedRoute,
    CustomerId,
    ServicesDep,
    documented_bearer,
)
from webhook_relay.api.schemas import AttemptResponse, DeliveryDetailsResponse, ErrorResponse
from webhook_relay.errors import NotFoundError
from webhook_relay.ids import IdPrefix, format_id, parse_id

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
    parsed = parse_id(IdPrefix.DELIVERY, delivery_id)
    if parsed is None:
        raise NotFoundError("Delivery not found")
    found = await services.deliveries.get(customer_id, parsed)
    delivery = found.delivery
    return DeliveryDetailsResponse(
        id=format_id(IdPrefix.DELIVERY, delivery.id),
        event_id=format_id(IdPrefix.EVENT, delivery.event_id),
        endpoint_id=format_id(IdPrefix.ENDPOINT, delivery.endpoint_id),
        status=delivery.status,
        next_attempt_at=delivery.next_attempt_at,
        failure_reason=delivery.failure_reason,
        created_at=delivery.created_at,
        updated_at=delivery.updated_at,
        completed_at=delivery.completed_at,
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
