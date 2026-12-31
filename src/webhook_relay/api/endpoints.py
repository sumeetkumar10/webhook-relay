"""Routes for a customer's endpoints."""

from uuid import UUID

from fastapi import APIRouter, Response, status

from webhook_relay.api.dependencies import (
    AuthenticatedRoute,
    CustomerId,
    ServicesDep,
    documented_bearer,
)
from webhook_relay.api.schemas import (
    EndpointCreate,
    EndpointCreatedResponse,
    EndpointListResponse,
    EndpointResponse,
    EndpointUpdate,
    ErrorResponse,
)
from webhook_relay.errors import NotFoundError
from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.services.endpoints import EndpointInfo

router = APIRouter(
    prefix="/v1/endpoints",
    tags=["endpoints"],
    route_class=AuthenticatedRoute,
    dependencies=[documented_bearer],
    responses={code: {"model": ErrorResponse} for code in (401, 503)},
)


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    responses={code: {"model": ErrorResponse} for code in (400, 408, 409, 413, 422)},
)
async def register_endpoint(
    body: EndpointCreate, customer_id: CustomerId, services: ServicesDep, response: Response
) -> EndpointCreatedResponse:
    """Register an endpoint. Only this response shows the signing secret.

    After a 503 the endpoint may exist, so list the endpoints before trying again.
    """
    created = await services.endpoints.register(customer_id, body.url)
    response.headers["Cache-Control"] = "no-store"
    return EndpointCreatedResponse(
        **_to_response(created.endpoint).model_dump(), signing_secret=created.signing_secret
    )


@router.get("")
async def list_endpoints(customer_id: CustomerId, services: ServicesDep) -> EndpointListResponse:
    found = await services.endpoints.list_for_customer(customer_id)
    return EndpointListResponse(endpoints=[_to_response(endpoint) for endpoint in found])


@router.get("/{endpoint_id}", responses={404: {"model": ErrorResponse}})
async def get_endpoint(
    endpoint_id: str, customer_id: CustomerId, services: ServicesDep
) -> EndpointResponse:
    return _to_response(await services.endpoints.get(customer_id, _parse(endpoint_id)))


@router.patch(
    "/{endpoint_id}",
    responses={code: {"model": ErrorResponse} for code in (400, 404, 408, 409, 413, 422)},
)
async def update_endpoint(
    endpoint_id: str, body: EndpointUpdate, customer_id: CustomerId, services: ServicesDep
) -> EndpointResponse:
    """Disable or enable an endpoint.

    After a disable has returned, no new attempt starts. An attempt that has already started may
    finish, and can still succeed. All other unfinished deliveries end as `failed` with reason
    `endpoint_disabled`. With a large backlog this takes some seconds, and until then they are shown
    as `pending`.

    Enabling never resumes those deliveries, not even if it follows at once. Replay them instead. An
    attempt that had started before the disable may also fail after the endpoint was enabled again.
    Its delivery then ends as `endpoint_disabled` too, possibly after a call to `replay-failed` has
    answered `has_more: false`. It is in the failed list, and a later replay delivers it.

    Enabling returns `409` if the customer is at the limit of active endpoints.
    """
    parsed = _parse(endpoint_id)
    if body.status == "active":
        return _to_response(await services.endpoints.enable(customer_id, parsed))
    return _to_response(await services.endpoints.disable(customer_id, parsed))


def _parse(endpoint_id: str) -> UUID:
    parsed = parse_id(IdPrefix.ENDPOINT, endpoint_id)
    if parsed is None:
        raise NotFoundError("Endpoint not found")
    return parsed


def _to_response(endpoint: EndpointInfo) -> EndpointResponse:
    return EndpointResponse(
        id=format_id(IdPrefix.ENDPOINT, endpoint.id),
        url=endpoint.url,
        status=endpoint.status,
        created_at=endpoint.created_at,
        updated_at=endpoint.updated_at,
    )
