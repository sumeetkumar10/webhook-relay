"""What routes can ask FastAPI for, and how customers authenticate."""

from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import Annotated, Any
from uuid import UUID

from fastapi import Depends, Request, Response, Security
from fastapi.routing import APIRoute
from fastapi.security import HTTPBearer

from webhook_relay.api.body import BodyLimits, read_body, with_body
from webhook_relay.api.errors import error_response
from webhook_relay.services.api_keys import ApiKeyService
from webhook_relay.services.deliveries import DeliveryService
from webhook_relay.services.endpoints import EndpointService
from webhook_relay.services.events import EventService
from webhook_relay.services.readiness import ReadinessService
from webhook_relay.services.replay import ReplayService


@dataclass(frozen=True)
class Services:
    body_limits: BodyLimits
    readiness: ReadinessService
    api_keys: ApiKeyService
    endpoints: EndpointService
    events: EventService
    deliveries: DeliveryService
    replay: ReplayService


def get_services(request: Request) -> Services:
    services: Services = request.app.state.services
    return services


class AuthenticatedRoute(APIRoute):
    """A route that checks the API key before anything reads the body, and limits the body.

    FastAPI parses the body before it runs dependencies. With an ordinary dependency, a request
    with a bad key and a bad body would get 422 instead of 401. FastAPI's own body limit is not
    used, because it can answer 413 before the key is checked and has no time limit.
    """

    # Any is part of the signature that FastAPI defines for this method.
    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handle = super().get_route_handler()

        async def authenticate_and_handle(request: Request) -> Response:
            scheme, _, api_key = request.headers.get("authorization", "").partition(" ")
            customer_id = None
            if scheme.lower() == "bearer" and api_key:
                customer_id = await get_services(request).api_keys.authenticate(api_key)
            if customer_id is None:
                # The same for every reason, so that it tells nothing about the key.
                return error_response(
                    401,
                    "unauthorized",
                    "Missing or invalid API key",
                    headers={"WWW-Authenticate": "Bearer"},
                )
            request.state.customer_id = customer_id
            if self.body_field is not None:
                # FastAPI is about to read the body. Routes without a body model do it themselves.
                body = await read_body(request, get_services(request).body_limits)
                request = with_body(request, body)
            return await handle(request)

        return authenticate_and_handle


def get_customer_id(request: Request) -> UUID:
    # Fails if the route is not an AuthenticatedRoute, so a mistake cannot open a route.
    customer_id: UUID = request.state.customer_id
    return customer_id


ServicesDep = Annotated[Services, Depends(get_services)]
CustomerId = Annotated[UUID, Depends(get_customer_id)]
# Only describes the scheme in the OpenAPI document. AuthenticatedRoute does the check.
documented_bearer = Security(HTTPBearer(auto_error=False))
