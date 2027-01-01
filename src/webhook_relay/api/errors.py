"""Turns errors into responses that never repeat what the client sent."""

from http import HTTPStatus

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException
from starlette.requests import ClientDisconnect

from webhook_relay.errors import (
    DatabaseUnavailableError,
    DeliveryNotFailedError,
    EndpointDisabledError,
    EndpointLimitError,
    IdempotencyKeyReusedError,
    InvalidPayloadError,
    InvalidUrlError,
    NotFoundError,
    WebhookRelayError,
)


class RequestError(WebhookRelayError):
    """The API refuses a request before it reaches a service. The message is safe to show."""

    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code


def error_response(
    status_code: int, code: str, message: str, headers: dict[str, str] | None = None
) -> JSONResponse:
    content = {"error": {"code": code, "message": message}}
    return JSONResponse(content, status_code=status_code, headers=headers)


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(HTTPException)
    async def handle_http_error(_: Request, error: HTTPException) -> JSONResponse:
        phrase = HTTPStatus(error.status_code).phrase
        headers = dict(error.headers) if error.headers else None
        return error_response(
            error.status_code, phrase.lower().replace(" ", "_"), phrase, headers=headers
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(_: Request, error: RequestValidationError) -> JSONResponse:
        return error_response(422, "invalid_request", _describe(error))

    @app.exception_handler(RequestError)
    async def handle_request_error(_: Request, error: RequestError) -> JSONResponse:
        return error_response(error.status_code, error.code, str(error))

    @app.exception_handler(ClientDisconnect)
    async def handle_disconnect(_: Request, __: ClientDisconnect) -> JSONResponse:
        # Nobody receives this. It keeps an everyday event from being logged as a server error.
        return error_response(400, "client_disconnected", "The client closed the connection")

    @app.exception_handler(NotFoundError)
    async def handle_not_found(_: Request, error: NotFoundError) -> JSONResponse:
        return error_response(404, "not_found", str(error))

    @app.exception_handler(InvalidUrlError)
    async def handle_invalid_url(_: Request, error: InvalidUrlError) -> JSONResponse:
        return error_response(400, "invalid_url", str(error))

    @app.exception_handler(InvalidPayloadError)
    async def handle_invalid_payload(_: Request, error: InvalidPayloadError) -> JSONResponse:
        return error_response(400, "invalid_payload", str(error))

    @app.exception_handler(IdempotencyKeyReusedError)
    async def handle_reused_key(_: Request, error: IdempotencyKeyReusedError) -> JSONResponse:
        return error_response(422, "idempotency_key_reused", str(error))

    @app.exception_handler(EndpointLimitError)
    async def handle_endpoint_limit(_: Request, error: EndpointLimitError) -> JSONResponse:
        return error_response(409, "endpoint_limit_reached", str(error))

    @app.exception_handler(EndpointDisabledError)
    async def handle_disabled_endpoint(_: Request, error: EndpointDisabledError) -> JSONResponse:
        return error_response(409, "endpoint_disabled", str(error))

    @app.exception_handler(DeliveryNotFailedError)
    async def handle_not_failed(_: Request, error: DeliveryNotFailedError) -> JSONResponse:
        return error_response(409, "delivery_not_failed", str(error))

    @app.exception_handler(DatabaseUnavailableError)
    async def handle_unavailable(_: Request, __: DatabaseUnavailableError) -> JSONResponse:
        return error_response(503, "service_unavailable", "The service is temporarily unavailable")

    @app.exception_handler(Exception)
    async def handle_unexpected_error(_: Request, __: Exception) -> JSONResponse:
        # Starlette raises the error again after this response, and uvicorn logs it.
        return error_response(500, "internal_error", "Internal server error")


def _describe(error: RequestValidationError) -> str:
    """Name the first problem without input values or field names that the client made up."""
    problem = error.errors()[0]
    kind = str(problem["type"])
    location = problem["loc"]
    if kind == "json_invalid":
        return "The body is not valid JSON"
    if kind == "extra_forbidden":
        return "The body has an unknown field"
    if len(location) == 2 and isinstance(location[1], str):
        return f"Invalid value for '{location[1]}': {kind}"
    return "The body must be a JSON object with content type application/json"
