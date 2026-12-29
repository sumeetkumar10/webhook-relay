"""Reads request bodies with a limit on their size and on the time they take."""

import asyncio
from dataclasses import dataclass

from fastapi import Request
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from webhook_relay.api.errors import RequestError


@dataclass(frozen=True)
class BodyLimits:
    max_bytes: int
    timeout_seconds: float


async def read_body(request: Request, limits: BodyLimits) -> bytes:
    """Read the whole body, but never keep more than the limit.

    The time limit is for the whole body, so a client cannot stretch it with many small pieces.
    """
    too_large = RequestError(
        413, "payload_too_large", f"The body is larger than {limits.max_bytes} bytes"
    )
    declared = request.headers.get("content-length", "")
    if declared.isdecimal() and int(declared) > limits.max_bytes:
        raise too_large
    body = bytearray()
    try:
        async with asyncio.timeout(limits.timeout_seconds):
            async for chunk in request.stream():
                if len(body) + len(chunk) > limits.max_bytes:
                    raise too_large
                body += chunk
    except TimeoutError:
        raise RequestError(
            408, "request_timeout", f"The body did not arrive in {limits.timeout_seconds:g} seconds"
        ) from None
    return bytes(body)


def with_body(request: Request, body: bytes) -> Request:
    """The same request with a body that was already read, for code that reads it itself."""
    replayed = False

    async def receive() -> Message:
        nonlocal replayed
        if replayed:
            return await request.receive()
        replayed = True
        return {"type": "http.request", "body": body, "more_body": False}

    return Request(request.scope, receive)


class CloseUnreadBodyMiddleware:
    """Closes the connection if the response starts before the whole request body was read.

    Otherwise uvicorn keeps the connection and goes on receiving the body that we refused.
    """

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or not _has_body(Headers(scope=scope)):
            await self._app(scope, receive, send)
            return
        body_was_read = False

        async def receive_and_note_end() -> Message:
            nonlocal body_was_read
            message = await receive()
            if message["type"] == "http.request" and not message.get("more_body", False):
                body_was_read = True
            return message

        async def send_and_close(message: Message) -> None:
            if message["type"] == "http.response.start" and not body_was_read:
                MutableHeaders(scope=message)["Connection"] = "close"
            await send(message)

        await self._app(scope, receive_and_note_end, send_and_close)


def _has_body(headers: Headers) -> bool:
    return headers.get("content-length", "0") != "0" or "transfer-encoding" in headers
