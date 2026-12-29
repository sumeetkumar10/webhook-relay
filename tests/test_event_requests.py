"""Which POST /v1/events requests are refused, how, and in which order."""

import json

import httpx
import pytest
from conftest import TestCustomer, api_settings, running_client, stored_events
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.api.app import create_app
from webhook_relay.settings import DatabaseSettings

type Headers = list[tuple[bytes, bytes]]

JSON_TYPE = (b"Content-Type", b"application/json")
KEY = (b"Idempotency-Key", b"order-1")


async def post(
    client: httpx.AsyncClient, customer: TestCustomer, headers: Headers, body: bytes = b"{}"
) -> tuple[int, str | None]:
    auth = (b"Authorization", customer.auth["Authorization"].encode())
    response = await client.post("/v1/events", content=body, headers=[auth, *headers])
    return response.status_code, response.json().get("error", {}).get("code")


@pytest.mark.parametrize(
    "key",
    [b"k", b"k" * 255, b"order-1001:paid/v2", b'"8e03978e-40d5"', bytes(range(0x21, 0x2C)), b"~-"],
)
async def test_valid_idempotency_key(
    client: httpx.AsyncClient,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
    key: bytes,
) -> None:
    headers = [JSON_TYPE, (b"Idempotency-Key", key)]
    assert await post(client, customer, headers) == (202, None)
    (event,) = await stored_events(sessions, customer)
    assert event.idempotency_key == key.decode()


@pytest.mark.parametrize(
    "keys",
    [
        [],
        [b""],
        [b"k" * 256],
        [b"a b"],
        [b"a,b"],
        [b"a, a"],
        [b"a\tb"],
        [b"a\x7f"],
        ["\u00e9".encode()],
        ["\u00e9".encode("latin-1")],
        [b"a", b"a"],
        [b"a", b"b"],
    ],
)
async def test_invalid_idempotency_key(
    client: httpx.AsyncClient, customer: TestCustomer, keys: list[bytes]
) -> None:
    headers = [JSON_TYPE, *((b"Idempotency-Key", key) for key in keys)]
    assert await post(client, customer, headers) == (400, "invalid_idempotency_key")


@pytest.mark.parametrize(
    ("headers", "status"),
    [
        ([JSON_TYPE], 202),
        ([(b"Content-Type", b"Application/JSON; charset=utf-8")], 202),
        ([], 415),
        ([(b"Content-Type", b"")], 415),
        ([(b"Content-Type", b"text/plain")], 415),
        ([(b"Content-Type", b"application/problem+json")], 415),
        ([(b"Content-Type", b"application/jsonx")], 415),
        ([JSON_TYPE, JSON_TYPE], 415),
        ([JSON_TYPE, (b"Content-Encoding", b"identity")], 202),
        ([JSON_TYPE, (b"Content-Encoding", b"gzip")], 415),
        ([JSON_TYPE, (b"Content-Encoding", b"identity, gzip")], 415),
        ([JSON_TYPE, (b"Content-Encoding", b"identity"), (b"Content-Encoding", b"br")], 415),
    ],
)
async def test_media_type(
    client: httpx.AsyncClient, customer: TestCustomer, headers: Headers, status: int
) -> None:
    code = None if status == 202 else "unsupported_media_type"
    assert await post(client, customer, [*headers, KEY]) == (status, code)


@pytest.mark.parametrize(
    "body",
    [b"", b"{", b'{"a": NaN}', b'"\xff"', b"\xef\xbb\xbf{}", b"[" * 200_000],
    ids=["empty", "broken", "nan", "not-utf-8", "bom", "deep"],
)
async def test_invalid_payload(
    client: httpx.AsyncClient,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
    body: bytes,
) -> None:
    assert await post(client, customer, [JSON_TYPE, KEY], body) == (400, "invalid_payload")
    assert await stored_events(sessions, customer) == []


async def test_order_of_checks(database: DatabaseSettings, customer: TestCustomer) -> None:
    """Starts with everything wrong, then repairs one thing at a time."""
    wrong_key = TestCustomer(customer.id, customer.key_id, "whr_wrong")
    gzip = (b"Content-Encoding", b"gzip")
    big, broken = b"x" * 100, b"x"
    async with running_client(create_app(api_settings(database, max_payload_bytes=50))) as client:
        assert [
            await post(client, wrong_key, [gzip], big),
            await post(client, customer, [gzip], big),
            await post(client, customer, [gzip, JSON_TYPE], big),
            await post(client, customer, [JSON_TYPE], big),
            await post(client, customer, [JSON_TYPE, KEY], big),
            await post(client, customer, [JSON_TYPE, KEY], broken),
            await post(client, customer, [JSON_TYPE, KEY]),
            await post(client, customer, [JSON_TYPE, KEY], broken),
            await post(client, customer, [JSON_TYPE, KEY], b"[]"),
        ] == [
            (401, "unauthorized"),
            (415, "unsupported_media_type"),
            (415, "unsupported_media_type"),
            (400, "invalid_idempotency_key"),
            (413, "payload_too_large"),
            (400, "invalid_payload"),
            (202, None),
            (400, "invalid_payload"),
            (422, "idempotency_key_reused"),
        ]


async def test_the_two_422_cases_have_different_codes(
    client: httpx.AsyncClient, customer: TestCustomer
) -> None:
    await post(client, customer, [JSON_TYPE, KEY])
    assert await post(client, customer, [JSON_TYPE, KEY], b"[]") == (422, "idempotency_key_reused")
    shape = await client.post("/v1/endpoints", json={}, headers=customer.auth)
    assert (shape.status_code, shape.json()["error"]["code"]) == (422, "invalid_request")


async def test_openapi_describes_the_header_and_the_body(client: httpx.AsyncClient) -> None:
    document = (await client.get("/openapi.json")).json()
    operation = document["paths"]["/v1/events"]["post"]
    assert [parameter["name"] for parameter in operation["parameters"]] == ["Idempotency-Key"]
    assert list(operation["requestBody"]["content"]) == ["application/json"]
    statuses = {int(status) for status in operation["responses"]}
    assert statuses == {202, 400, 401, 408, 413, 415, 422, 503}
    assert "payload" not in json.dumps(document["components"]["schemas"]["EventResponse"])
