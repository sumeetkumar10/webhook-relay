"""Routes for events."""

import re

from fastapi import APIRouter, Request, Response, status

from webhook_relay.api.body import read_body
from webhook_relay.api.dependencies import (
    AuthenticatedRoute,
    CustomerId,
    ServicesDep,
    documented_bearer,
)
from webhook_relay.api.disconnect import run_while_connected
from webhook_relay.api.errors import RequestError
from webhook_relay.api.schemas import (
    DeliveryResponse,
    ErrorResponse,
    EventAcceptedResponse,
    EventResponse,
)
from webhook_relay.errors import NotFoundError
from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.models import MAX_IDEMPOTENCY_KEY_LENGTH

# Visible ASCII without the comma, because a proxy may join repeated headers with one.
IDEMPOTENCY_KEY_PATTERN = rf"[!-+\--~]{{1,{MAX_IDEMPOTENCY_KEY_LENGTH}}}"

router = APIRouter(
    prefix="/v1/events",
    tags=["events"],
    route_class=AuthenticatedRoute,
    dependencies=[documented_bearer],
    responses={code: {"model": ErrorResponse} for code in (401, 503)},
)


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        202: {
            "headers": {
                "Idempotent-Replayed": {
                    "description": "`true` if an earlier request created the event",
                    "schema": {"type": "string"},
                }
            }
        },
        **{code: {"model": ErrorResponse} for code in (400, 408, 413, 415, 422)},
    },
    # Described by hand. With ordinary parameters FastAPI would parse the body, and would check the
    # header after reading it.
    openapi_extra={
        "parameters": [
            {
                "name": "Idempotency-Key",
                "in": "header",
                "required": True,
                "description": "Unique per event. Send the same key and bytes again to retry.",
                "schema": {"type": "string", "pattern": f"^{IDEMPOTENCY_KEY_PATTERN}$"},
            }
        ],
        "requestBody": {
            "required": True,
            "description": "The payload. Any JSON value; its exact bytes are delivered.",
            "content": {"application/json": {"schema": {}}},
        },
    },
)
async def accept_event(
    request: Request, customer_id: CustomerId, services: ServicesDep, response: Response
) -> EventAcceptedResponse:
    """Accept an event for all active endpoints. The body is the payload.

    After a 503 the event may or may not be stored. Retry with the same key and the same bytes.
    """
    _check_media_type(request)
    idempotency_key = _idempotency_key(request)
    payload = await read_body(request, services.body_limits)
    accepted = await run_while_connected(
        request, services.events.accept(customer_id, idempotency_key, payload)
    )
    if accepted.replayed:
        response.headers["Idempotent-Replayed"] = "true"
    return EventAcceptedResponse(
        id=format_id(IdPrefix.EVENT, accepted.id),
        created_at=accepted.created_at,
        delivery_count=accepted.delivery_count,
    )


@router.get("/{event_id}", responses={404: {"model": ErrorResponse}})
async def get_event(event_id: str, customer_id: CustomerId, services: ServicesDep) -> EventResponse:
    """Read an event and its deliveries. The payload is never returned."""
    parsed = parse_id(IdPrefix.EVENT, event_id)
    if parsed is None:
        raise NotFoundError("Event not found")
    event = await services.events.get(customer_id, parsed)
    return EventResponse(
        id=format_id(IdPrefix.EVENT, event.id),
        created_at=event.created_at,
        delivery_count=len(event.deliveries),
        deliveries=[
            DeliveryResponse(
                id=format_id(IdPrefix.DELIVERY, delivery.id),
                endpoint_id=format_id(IdPrefix.ENDPOINT, delivery.endpoint_id),
                status=delivery.status,
                next_attempt_at=delivery.next_attempt_at,
                created_at=delivery.created_at,
            )
            for delivery in event.deliveries
        ],
    )


def _check_media_type(request: Request) -> None:
    content_types = request.headers.getlist("content-type")
    media_types = [value.partition(";")[0].strip().lower() for value in content_types]
    if media_types != ["application/json"]:
        raise RequestError(
            415, "unsupported_media_type", "The content type must be application/json"
        )
    encodings = ",".join(request.headers.getlist("content-encoding")).split(",")
    if any(encoding.strip().lower() not in {"", "identity"} for encoding in encodings):
        raise RequestError(415, "unsupported_media_type", "The body must not be compressed")


def _idempotency_key(request: Request) -> str:
    keys = request.headers.getlist("idempotency-key")
    if len(keys) != 1 or not re.fullmatch(IDEMPOTENCY_KEY_PATTERN, keys[0]):
        raise RequestError(
            400,
            "invalid_idempotency_key",
            f"Send exactly one Idempotency-Key header with 1 to {MAX_IDEMPOTENCY_KEY_LENGTH}"
            " visible ASCII characters and no comma",
        )
    return keys[0]
