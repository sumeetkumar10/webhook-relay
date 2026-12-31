"""Routes for a customer's endpoints."""

from uuid import UUID

from fastapi import APIRouter, Request, Response, status

from webhook_relay.api.dependencies import (
    AuthenticatedRoute,
    CustomerId,
    ServicesDep,
    documented_bearer,
)
from webhook_relay.api.errors import RequestError
from webhook_relay.api.paging import (
    CursorScope,
    ListName,
    documented_parameters,
    read_cursor,
    read_limit,
    read_parameters,
)
from webhook_relay.api.schemas import (
    EndpointCreate,
    EndpointCreatedResponse,
    EndpointListResponse,
    EndpointResponse,
    EndpointUpdate,
    ErrorResponse,
    ReplayFailedRequest,
    ReplayFailedResponse,
)
from webhook_relay.errors import NotFoundError
from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.services.deliveries import parse_failure_reason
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


@router.get(
    "",
    responses={400: {"model": ErrorResponse}},
    openapi_extra=documented_parameters("limit", "cursor"),
)
async def list_endpoints(
    request: Request, customer_id: CustomerId, services: ServicesDep
) -> EndpointListResponse:
    """List endpoints, the oldest first, disabled ones included.

    Unless `next_cursor` is null, there are more. Pass it as `cursor` to get the next page.
    """
    parameters = read_parameters(request, "limit", "cursor")
    scope = CursorScope(ListName.ENDPOINTS, customer_id)
    page = await services.endpoints.list_for_customer(
        customer_id, after=read_cursor(parameters, scope), limit=read_limit(parameters)
    )
    return EndpointListResponse(
        endpoints=[_to_response(endpoint) for endpoint in page.items],
        next_cursor=scope.encode(page.next_after) if page.next_after else None,
    )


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


@router.post(
    "/{endpoint_id}/replay-failed",
    status_code=status.HTTP_202_ACCEPTED,
    responses={code: {"model": ErrorResponse} for code in (400, 404, 408, 409, 413, 422)},
)
async def replay_failed(
    endpoint_id: str,
    customer_id: CustomerId,
    services: ServicesDep,
    body: ReplayFailedRequest | None = None,
) -> ReplayFailedResponse:
    """Replay the failed deliveries of an endpoint, oldest first, or only those with one reason.

    One call replays a limited number. Call again while `has_more` is `true`. That is always safe,
    also after a `503` or a lost response, because only failed deliveries are replayed.

    Shortly after a disable, `has_more` can be `true` with `replayed: 0`: deliveries are still being
    stopped. Wait a second before the next call. An attempt that had started before the disable can
    still fail after `has_more` was `false`. Its delivery then appears in the failed list, and a
    later call replays it.
    """
    reason = None
    if body is not None and body.failure_reason is not None:
        reason = parse_failure_reason(body.failure_reason)
        if reason is None:
            raise RequestError(400, "invalid_failure_reason", "There is no such failure reason")
    result = await services.replay.replay_failed(customer_id, _parse(endpoint_id), reason)
    return ReplayFailedResponse(replayed=result.replayed, has_more=result.has_more)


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
