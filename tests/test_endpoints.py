import base64
from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest
from conftest import TestCustomer, api_settings, running_client

from webhook_relay.api.app import create_app
from webhook_relay.ids import IdPrefix, format_id
from webhook_relay.settings import DatabaseSettings

URL = "https://example.com/hook"


class FixedClock:
    def now(self) -> datetime:
        return datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


async def register(
    client: httpx.AsyncClient, customer: TestCustomer, url: str = URL
) -> httpx.Response:
    return await client.post("/v1/endpoints", json={"url": url}, headers=customer.auth)


async def test_secret_is_shown_once(database: DatabaseSettings, customer: TestCustomer) -> None:
    async with running_client(create_app(api_settings(database), FixedClock())) as client:
        response = await register(client, customer, "https://EXAMPLE.com/hook")
        created = response.json()
        secret = created.pop("signing_secret")
        one = await client.get(f"/v1/endpoints/{created['id']}", headers=customer.auth)
        every = await client.get("/v1/endpoints", headers=customer.auth)

    assert response.status_code == 201
    assert response.headers["cache-control"] == "no-store"
    assert len(base64.b64decode(secret.removeprefix("whsec_"), validate=True)) == 32
    assert created == {
        "id": created["id"],
        "url": URL,
        "status": "active",
        "created_at": "2026-01-02T03:04:05Z",
        "updated_at": "2026-01-02T03:04:05Z",
    }
    assert one.json() == created
    assert every.json() == {"endpoints": [created]}
    assert "whsec_" not in one.text + every.text


async def test_customers_cannot_see_each_others_endpoints(
    client: httpx.AsyncClient, customer: TestCustomer, other_customer: TestCustomer
) -> None:
    mine = (await register(client, customer)).json()["id"]
    theirs = (await register(client, other_customer)).json()["id"]

    listed = (await client.get("/v1/endpoints", headers=customer.auth)).json()["endpoints"]
    assert [endpoint["id"] for endpoint in listed] == [mine]

    foreign = await client.get(f"/v1/endpoints/{theirs}", headers=customer.auth)
    missing_id = format_id(IdPrefix.ENDPOINT, uuid4())
    missing = await client.get(f"/v1/endpoints/{missing_id}", headers=customer.auth)
    assert foreign.status_code == missing.status_code == 404
    assert foreign.content == missing.content


async def test_malformed_id_is_not_found(client: httpx.AsyncClient, customer: TestCustomer) -> None:
    raw = uuid4()
    for bad in ("x", str(raw), raw.hex, f"cus_{raw.hex}", f"ep_{raw}", f"ep_{raw.hex}0"):
        response = await client.get(f"/v1/endpoints/{bad}", headers=customer.auth)
        assert response.status_code == 404


@pytest.mark.parametrize(
    "url",
    [
        "http://hidden.example/",
        "https://name:hidden@example.com/",
        "https://example.com:8443/hidden",
        "https://example.com/#hidden",
        "hidden",
    ],
)
async def test_unacceptable_url(
    client: httpx.AsyncClient, customer: TestCustomer, url: str
) -> None:
    response = await register(client, customer, url)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_url"
    assert "hidden" not in response.text
    listed = await client.get("/v1/endpoints", headers=customer.auth)
    assert listed.json() == {"endpoints": []}


async def test_url_that_is_not_valid_unicode(
    client: httpx.AsyncClient, customer: TestCustomer
) -> None:
    headers = {**customer.auth, "Content-Type": "application/json"}
    body = b'{"url": "https://example.com/\\ud800hidden"}'
    response = await client.post("/v1/endpoints", content=body, headers=headers)
    assert response.status_code == 400
    assert "hidden" not in response.text


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"{hidden",
        b"[]",
        b'"hidden"',
        b"{}",
        b'{"url": null}',
        b'{"url": 7}',
        b'{"url": ["https://name:hidden@example.com/"]}',
        b'{"url": "https://name:hidden@example.com/", "hidden": 1}',
    ],
)
async def test_wrong_body_shape(
    client: httpx.AsyncClient, customer: TestCustomer, body: bytes
) -> None:
    headers = {**customer.auth, "Content-Type": "application/json"}
    response = await client.post("/v1/endpoints", content=body, headers=headers)
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_request"
    assert "hidden" not in response.text


async def test_settings_reach_the_url_check(
    database: DatabaseSettings, customer: TestCustomer
) -> None:
    settings = api_settings(
        database,
        allowed_endpoint_ports="443, 8443",
        receiver_allowlist="receiver.test:8080",
    )
    async with running_client(create_app(settings)) as client:
        for url, status in (
            ("https://example.com:8443/", 201),
            ("https://example.com:9443/", 400),
            ("http://receiver.test:8080/", 201),
            ("http://receiver.test:8081/", 400),
        ):
            assert (await register(client, customer, url)).status_code == status
