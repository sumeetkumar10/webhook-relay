"""Request and response bodies."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict


class HealthResponse(BaseModel):
    status: Literal["ok", "unavailable"]


class EndpointCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    url: str


class EndpointResponse(BaseModel):
    id: str
    url: str
    status: Literal["active", "disabled"]
    created_at: datetime
    updated_at: datetime


class EndpointCreatedResponse(EndpointResponse):
    signing_secret: str


class EndpointListResponse(BaseModel):
    endpoints: list[EndpointResponse]


class ErrorDetail(BaseModel):
    code: str
    message: str


class ErrorResponse(BaseModel):
    error: ErrorDetail
