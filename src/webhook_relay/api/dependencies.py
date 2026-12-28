"""What routes can ask FastAPI for."""

from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Request

from webhook_relay.services.readiness import ReadinessService


@dataclass(frozen=True)
class Services:
    readiness: ReadinessService


def get_services(request: Request) -> Services:
    services: Services = request.app.state.services
    return services


ServicesDep = Annotated[Services, Depends(get_services)]
