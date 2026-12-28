"""Health routes for operators and containers."""

from fastapi import APIRouter, Response, status

from webhook_relay.api.dependencies import ServicesDep
from webhook_relay.api.schemas import HealthResponse

router = APIRouter(tags=["health"])


@router.get("/healthz")
async def healthz() -> HealthResponse:
    """The process is running. Never touches Postgres."""
    return HealthResponse(status="ok")


@router.get("/readyz", responses={503: {"model": HealthResponse}})
async def readyz(services: ServicesDep, response: Response) -> HealthResponse:
    """Postgres answers a query."""
    if await services.readiness.is_ready():
        return HealthResponse(status="ok")
    response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return HealthResponse(status="unavailable")
