"""Routes for deliveries."""

from uuid import UUID

from fastapi import APIRouter, Request, status

from webhook_relay.api.dependencies import (
    AuthenticatedRoute,
    CustomerId,
    ServicesDep,
    documented_bearer,
)
from webhook_relay.api.paging import (
    CursorScope,
    ListName,
    documented_parameters,
    invalid_parameter,
    read_cursor,
    read_limit,
    read_parameters,
)
from webhook_relay.api.schemas import (
    AttemptResponse,
    DeliveryDetailsResponse,
    DeliveryListResponse,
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


@router.get(
    "",
    responses={code: {"model": ErrorResponse} for code in (400, 404)},
    openapi_extra=documented_parameters("status", "endpoint_id", "limit", "cursor"),
)
async def list_deliveries(
    request: Request, customer_id: CustomerId, services: ServicesDep
) -> DeliveryListResponse:
    """List failed deliveries, the newest failure first.

    Unless `next_cursor` is null, there are more. Pass it as `cursor`, with the same filter, to get
    the next page. What stays failed appears exactly once, also when other deliveries are replayed
    or fail in between. New failures appear in the next listing.
    """
    parameters = read_parameters(request, "status", "endpoint_id", "limit", "cursor")
    if parameters.get("status") != "failed":
        raise invalid_parameter("'status' is required and must be 'failed'")
    endpoint_id = None
    if "endpoint_id" in parameters:
        endpoint_id = parse_id(IdPrefix.ENDPOINT, parameters["endpoint_id"])
        if endpoint_id is None:
            raise invalid_parameter("'endpoint_id' is not the id of an endpoint")
    scope = CursorScope(ListName.FAILED_DELIVERIES, customer_id, endpoint_id)
    page = await services.deliveries.list_failed(
        customer_id,
        endpoint_id=endpoint_id,
        after=read_cursor(parameters, scope),
        limit=read_limit(parameters),
    )
    return DeliveryListResponse(
        deliveries=[_to_summary(delivery) for delivery in page.items],
        next_cursor=scope.encode(page.next_after) if page.next_after else None,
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
