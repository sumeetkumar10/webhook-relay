"""Limits on the size and the duration of request bodies, on every route that has one."""

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from uuid import uuid4

import httpx
import pytest
from conftest import TestCustomer, api_settings, running_client, running_server

from webhook_relay.api.app import create_app
from webhook_relay.settings import DatabaseSettings

LIMIT = 300
# Each route with a body of exactly this many bytes that it accepts.
ROUTES: dict[str, Callable[[int], bytes]] = {
    "/v1/endpoints": lambda size: b'{"url": "https://example.com/"}'.ljust(size),
    "/v1/events": lambda size: b'{"type": "test"}'.ljust(size),
}

pytestmark = pytest.mark.parametrize("path", ROUTES)


def headers_for(customer: TestCustomer) -> dict[str, str]:
    return {
        **customer.auth,
        "Content-Type": "application/json",
        "Idempotency-Key": uuid4().hex,
    }


async def in_chunks(body: bytes, size: int = 64) -> AsyncIterator[bytes]:
    for start in range(0, len(body), size):
        yield body[start : start + size]


def error_code(response: httpx.Response) -> str:
    code: str = response.json()["error"]["code"]
    return code


async def test_size_limit(database: DatabaseSettings, customer: TestCustomer, path: str) -> None:
    app = create_app(api_settings(database, max_payload_bytes=LIMIT))
    async with running_client(app) as client:
        for size, accepted in ((LIMIT, True), (LIMIT + 1, False)):
            body = ROUTES[path](size)
            declared = await client.post(path, content=body, headers=headers_for(customer))
            chunked = await client.post(
                path, content=in_chunks(body), headers=headers_for(customer)
            )
            assert "content-length" in declared.request.headers
            assert "content-length" not in chunked.request.headers
            for response in (declared, chunked):
                if accepted:
                    assert response.is_success
                    assert "connection" not in response.headers
                else:
                    assert (response.status_code, error_code(response)) == (
                        413,
                        "payload_too_large",
                    )
                    assert response.headers["connection"] == "close"


async def test_oversized_body_is_not_read_to_its_end(
    database: DatabaseSettings, customer: TestCustomer, path: str
) -> None:
    sent = 0

    async def endless() -> AsyncIterator[bytes]:
        nonlocal sent
        while True:
            sent += 100
            yield b" " * 100

    app = create_app(api_settings(database, max_payload_bytes=LIMIT))
    async with running_client(app) as client:
        response = await client.post(path, content=endless(), headers=headers_for(customer))
    assert response.status_code == 413
    assert sent == LIMIT + 100


async def test_key_is_checked_before_the_size(
    database: DatabaseSettings, customer: TestCustomer, path: str
) -> None:
    app = create_app(api_settings(database, max_payload_bytes=LIMIT))
    headers = {**headers_for(customer), "Authorization": "Bearer wrong"}
    async with running_client(app) as client:
        response = await client.post(path, content=b" " * 1000, headers=headers)
    assert response.status_code == 401
    assert response.headers["connection"] == "close"


async def test_slow_body(database: DatabaseSettings, customer: TestCustomer, path: str) -> None:
    """Every piece arrives quickly, but the whole body never does."""

    async def drip() -> AsyncIterator[bytes]:
        while True:
            yield b" "
            await asyncio.sleep(0.05)

    app = create_app(api_settings(database, body_timeout_seconds=0.4))
    async with running_client(app) as client:
        started = time.monotonic()
        async with asyncio.timeout(5):
            response = await client.post(path, content=drip(), headers=headers_for(customer))
    assert 0.4 <= time.monotonic() - started < 2
    assert (response.status_code, error_code(response)) == (408, "request_timeout")
    assert response.headers["connection"] == "close"


async def test_slow_uploads_hold_no_database_connection(
    database: DatabaseSettings, customer: TestCustomer, path: str
) -> None:
    uploads = 20  # The pool has 15 connections.
    started = 0
    all_started, finish = asyncio.Event(), asyncio.Event()

    async def wait_before_the_end() -> AsyncIterator[bytes]:
        nonlocal started
        yield ROUTES[path](50)
        started += 1
        if started == uploads:
            all_started.set()
        await finish.wait()

    settings = api_settings(database, database_timeout_seconds=1, max_active_endpoints=uploads)
    async with running_client(create_app(settings)) as client:
        requests = [
            asyncio.create_task(
                client.post(path, content=wait_before_the_end(), headers=headers_for(customer))
            )
            for _ in range(uploads)
        ]
        async with asyncio.timeout(10):
            await all_started.wait()
        # Would get 503 after a second if the uploads held the connections.
        assert (await client.get("/v1/endpoints", headers=customer.auth)).status_code == 200
        finish.set()
        assert all(response.is_success for response in await asyncio.gather(*requests))


async def exchange(port: int, path: str, headers: dict[str, str], body: bytes) -> tuple[int, bool]:
    """Send a request over a real connection. Returns the status, and whether it was closed."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        lines = [f"POST {path} HTTP/1.1", "Host: test", *(f"{k}: {v}" for k, v in headers.items())]
        writer.write("\r\n".join([*lines, "", ""]).encode() + body)
        async with asyncio.timeout(5):
            head = (await reader.readuntil(b"\r\n\r\n")).decode().lower()
            length = int(head.partition("content-length: ")[2].split("\r\n")[0])
            await reader.readexactly(length)
        try:
            async with asyncio.timeout(0.5):
                closed = await reader.read(1) == b""
        except TimeoutError:
            closed = False
        return int(head.split()[1]), closed
    finally:
        writer.close()


async def test_connection_is_closed_only_if_the_body_was_not_read(
    database: DatabaseSettings, customer: TestCustomer, path: str
) -> None:
    app = create_app(api_settings(database, max_payload_bytes=LIMIT, body_timeout_seconds=0.3))
    good = headers_for(customer)
    whole = ROUTES[path](50)
    cases: list[tuple[int, dict[str, str], bytes, bool]] = [
        (401, {**good, "Authorization": "Bearer wrong", "Content-Length": "200"}, b"{", True),
        (413, {**good, "Content-Length": "1000000"}, b"{", True),
        (408, {**good, "Content-Length": "200"}, b"{", True),
        (201 if path == "/v1/endpoints" else 202, {**good, "Content-Length": "50"}, whole, False),
    ]
    if path == "/v1/events":
        cases += [
            (415, {**good, "Content-Type": "text/plain", "Content-Length": "200"}, b"{", True),
            (400, {**good, "Idempotency-Key": "a b", "Content-Length": "200"}, b"{", True),
            (400, {**good, "Content-Length": "4"}, b"nope", False),
        ]
    async with running_server(app) as port:
        results = await asyncio.gather(
            *(exchange(port, path, headers, body) for _, headers, body, _ in cases)
        )
    assert results == [(status, closed) for status, _, _, closed in cases]


async def test_client_that_disconnects_while_sending(
    database: DatabaseSettings,
    customer: TestCustomer,
    path: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    async with running_server(create_app(api_settings(database))) as port:
        _, writer = await asyncio.open_connection("127.0.0.1", port)
        headers = {**headers_for(customer), "Content-Length": "50"}
        lines = [f"POST {path} HTTP/1.1", "Host: test", *(f"{k}: {v}" for k, v in headers.items())]
        writer.write("\r\n".join([*lines, "", ""]).encode() + b"{")
        await writer.drain()
        await asyncio.sleep(0.3)
        writer.close()
        async with asyncio.timeout(5):
            while f"POST {path} 400" not in caplog.text:  # noqa: ASYNC110 - a log has no event
                await asyncio.sleep(0.01)
    assert not [record for record in caplog.records if record.levelno >= logging.WARNING]
