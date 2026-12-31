import httpx
import pytest
from conftest import TestCustomer
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.clock import SystemClock
from webhook_relay.database import Database
from webhook_relay.services.api_keys import ApiKeyService

UNAUTHORIZED = {"error": {"code": "unauthorized", "message": "Missing or invalid API key"}}


async def test_valid_key(client: httpx.AsyncClient, customer: TestCustomer) -> None:
    response = await client.get("/v1/endpoints", headers=customer.auth)
    assert response.status_code == 200
    lowercase = {"Authorization": f"bearer {customer.api_key}"}
    assert (await client.get("/v1/endpoints", headers=lowercase)).status_code == 200


async def test_every_refused_key_gets_the_same_response(
    client: httpx.AsyncClient,
    customer: TestCustomer,
    other_customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    await ApiKeyService(Database(sessions), SystemClock()).revoke(other_customer.key_id)
    key = customer.api_key
    refused: list[dict[str, str]] = [
        {},
        {"Authorization": ""},
        {"Authorization": "Bearer"},
        {"Authorization": "Bearer "},
        {"Authorization": key},
        {"Authorization": f"Basic {key}"},
        {"Authorization": f"Bearer  {key}"},
        {"Authorization": f"Bearer {key}x"},
        {"Authorization": f"Bearer {key[:-1]}"},
        {"Authorization": f"Bearer {key.swapcase()}"},
        {"Authorization": f"Bearer whr_{'A' * 43}"},
        {"Authorization": "Bearer \N{LATIN SMALL LETTER E WITH ACUTE}"},
        other_customer.auth,
    ]
    responses = [
        await client.get(
            "/v1/endpoints",
            headers=[(name.encode(), value.encode("latin-1")) for name, value in headers.items()],
        )
        for headers in refused
    ]
    assert {response.status_code for response in responses} == {401}
    assert {response.content for response in responses} == {responses[0].content}
    assert {tuple(response.headers.items()) for response in responses} == {
        tuple(responses[0].headers.items())
    }
    assert responses[0].json() == UNAUTHORIZED
    assert responses[0].headers["www-authenticate"] == "Bearer"


@pytest.mark.parametrize("path", ["/v1/endpoints", "/v1/endpoints/ep_unknown"])
async def test_reads_need_a_key(client: httpx.AsyncClient, path: str) -> None:
    assert (await client.get(path)).status_code == 401


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/v1/deliveries?status=failed"),
        ("GET", "/v1/deliveries?cursor=broken"),
        ("PATCH", "/v1/endpoints/ep_unknown"),
        ("POST", "/v1/endpoints/ep_unknown/replay-failed"),
        ("POST", "/v1/deliveries/dlv_unknown/replay"),
    ],
)
async def test_replay_routes_need_a_key(client: httpx.AsyncClient, method: str, path: str) -> None:
    response = await client.request(method, path, content=b"{not json")
    assert (response.status_code, response.json()) == (401, UNAUTHORIZED)


async def test_key_is_checked_before_the_body(client: httpx.AsyncClient) -> None:
    for body in (b"{not json", b"[]", b'{"url": "http://bad"}', b""):
        response = await client.post(
            "/v1/endpoints",
            content=body,
            headers={"Authorization": "Bearer wrong", "Content-Type": "application/json"},
        )
        assert response.status_code == 401
        assert response.json() == UNAUTHORIZED


async def test_revoking_applies_to_the_next_request(
    client: httpx.AsyncClient,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    service = ApiKeyService(Database(sessions), SystemClock())
    second_key = await service.create(customer.id)
    assert (await client.get("/v1/endpoints", headers=customer.auth)).status_code == 200
    await service.revoke(customer.key_id)
    assert (await client.get("/v1/endpoints", headers=customer.auth)).status_code == 401
    # Another key of the same customer still works.
    still_valid = {"Authorization": f"Bearer {second_key.plaintext}"}
    assert (await client.get("/v1/endpoints", headers=still_valid)).status_code == 200
