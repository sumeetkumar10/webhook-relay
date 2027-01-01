"""Request and response bodies."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict


class HealthResponse(BaseModel):
    status: Literal["ok", "unavailable"]


class EndpointCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    url: str


class EndpointUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    status: Literal["active", "disabled"]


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
    # Null on the last page.
    next_cursor: str | None


class EventAcceptedResponse(BaseModel):
    id: str
    created_at: datetime
    delivery_count: int


class DeliveryResponse(BaseModel):
    id: str
    endpoint_id: str
    status: Literal["pending", "in_flight", "succeeded", "failed"]
    # Null when the status is final. In flight, it is still the time when it became due.
    next_attempt_at: datetime | None
    created_at: datetime


class AttemptResponse(BaseModel):
    number: int
    outcome: Literal["in_progress", "succeeded", "failed", "crashed"]
    status_code: int | None
    error_type: str | None
    duration_ms: int | None
    started_at: datetime
    finished_at: datetime | None


class DeliverySummaryResponse(DeliveryResponse):
    event_id: str
    failure_reason: (
        Literal["attempts_exhausted", "secret_error", "gone", "endpoint_disabled"] | None
    )
    updated_at: datetime
    completed_at: datetime | None


class DeliveryDetailsResponse(DeliverySummaryResponse):
    attempts: list[AttemptResponse]


class DeliveryListResponse(BaseModel):
    deliveries: list[DeliverySummaryResponse]
    # Null on the last page.
    next_cursor: str | None


class ReplayFailedRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    # Not a Literal, because an unknown reason has its own error code.
    failure_reason: str | None = None


class ReplayFailedResponse(BaseModel):
    replayed: int
    has_more: bool


class EventResponse(EventAcceptedResponse):
    deliveries: list[DeliveryResponse]


class ErrorDetail(BaseModel):
    code: str
    message: str


class ErrorResponse(BaseModel):
    error: ErrorDetail
