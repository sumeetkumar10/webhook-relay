"""Accepting events, fan-out and reading events back."""

import asyncio
from datetime import datetime
from uuid import UUID, uuid4

import httpx
import pytest
from conftest import (
    FixedClock,
    TestCustomer,
    api_settings,
    count_deliveries,
    disable_endpoints,
    register_endpoint,
    running_client,
    send_event,
    stored_events,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.api.app import create_app
from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.repositories import customers, deliveries
from webhook_relay.settings import DatabaseSettings


async def test_event_is_stored_and_fanned_out(
    database: DatabaseSettings,
    customer: TestCustomer,
    other_customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with running_client(create_app(api_settings(database), FixedClock())) as client:
        endpoints = {await register_endpoint(client, customer) for _ in range(2)}
        await register_endpoint(client, other_customer)
        response = await send_event(client, customer, "order-1", b'{"type": "payload-marker"}')
        accepted = response.json()
        read = await client.get(f"/v1/events/{accepted['id']}", headers=customer.auth)

    now = "2026-01-02T03:04:05Z"
    assert response.status_code == 202
    assert "idempotent-replayed" not in response.headers
    assert accepted == {"id": accepted["id"], "created_at": now, "delivery_count": 2}
    (event,) = await stored_events(sessions, customer)
    assert format_id(IdPrefix.EVENT, event.id) == accepted["id"]

    assert read.status_code == 200
    found = read.json()
    listed = found.pop("deliveries")
    assert found == accepted
    assert {delivery["endpoint_id"] for delivery in listed} == endpoints
    for delivery in listed:
        assert parse_id(IdPrefix.DELIVERY, delivery.pop("id"))
        del delivery["endpoint_id"]
        assert delivery == {"status": "pending", "next_attempt_at": now, "created_at": now}
    # Neither the payload nor the key.
    assert "payload-marker" not in read.text
    assert "order-1" not in read.text


@pytest.mark.parametrize(
    "payload",
    [
        b' { "a" :1,\r\n\t"a": 2.50, "b":1E+2 } \n',
        b"[" + b"9" * 5000 + b", 0.1000000000000000055511151231257827]",
        '{"é": "\U0001f600", "\\u00e9": "\\/"}'.encode(),
        b"null",
    ],
    ids=["spacing", "numbers", "unicode", "scalar"],
)
async def test_stored_bytes_equal_the_bytes_sent(
    client: httpx.AsyncClient,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
    payload: bytes,
) -> None:
    assert (await send_event(client, customer, "key", payload)).status_code == 202
    (event,) = await stored_events(sessions, customer)
    assert event.payload == payload


async def test_only_active_endpoints_get_a_delivery(
    client: httpx.AsyncClient, customer: TestCustomer, sessions: async_sessionmaker[AsyncSession]
) -> None:
    none = await send_event(client, customer, "no-endpoints")
    assert (none.status_code, none.json()["delivery_count"]) == (202, 0)

    await register_endpoint(client, customer)
    await disable_endpoints(sessions, customer)
    disabled = await send_event(client, customer, "only-disabled")
    assert (disabled.status_code, disabled.json()["delivery_count"]) == (202, 0)

    active = await register_endpoint(client, customer)
    one = await send_event(client, customer, "one-active")
    assert one.json()["delivery_count"] == 1
    read = await client.get(f"/v1/events/{one.json()['id']}", headers=customer.auth)
    assert [delivery["endpoint_id"] for delivery in read.json()["deliveries"]] == [active]

    # Endpoints registered later do not receive earlier events.
    earlier = await client.get(f"/v1/events/{none.json()['id']}", headers=customer.auth)
    assert (earlier.json()["delivery_count"], earlier.json()["deliveries"]) == (0, [])


async def test_failure_during_fan_out_stores_nothing(
    client: httpx.AsyncClient,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await register_endpoint(client, customer)
    fan_out = deliveries.fan_out

    async def insert_and_fail(
        session: AsyncSession, customer_id: UUID, event_id: UUID, now: datetime
    ) -> int:
        assert await fan_out(session, customer_id, event_id, now) == 1
        await session.execute(text("SELECT 1 / 0"))
        raise AssertionError("unreachable")

    with monkeypatch.context() as patch:
        patch.setattr(deliveries, "fan_out", insert_and_fail)
        assert (await send_event(client, customer, "key")).status_code == 500
    assert await stored_events(sessions, customer) == []
    assert await count_deliveries(sessions, customer) == 0

    # The key is still free.
    retry = await send_event(client, customer, "key")
    assert (retry.status_code, retry.json()["delivery_count"]) == (202, 1)
    assert "idempotent-replayed" not in retry.headers


async def test_accepting_does_not_wait_for_a_registration(
    client: httpx.AsyncClient, customer: TestCustomer, sessions: async_sessionmaker[AsyncSession]
) -> None:
    async with sessions.begin() as session:
        await customers.lock(session, customer.id)
        async with asyncio.timeout(2):
            response = await send_event(client, customer, "key")
    assert response.status_code == 202


async def test_unknown_malformed_and_foreign_events_look_the_same(
    client: httpx.AsyncClient, customer: TestCustomer, other_customer: TestCustomer
) -> None:
    foreign = (await send_event(client, other_customer, "key")).json()["id"]
    raw = uuid4()
    ids = [foreign, f"evt_{raw.hex}", "x", raw.hex, f"ep_{raw.hex}", f"evt_{raw}"]
    responses = [await client.get(f"/v1/events/{id_}", headers=customer.auth) for id_ in ids]
    assert {response.status_code for response in responses} == {404}
    assert {response.content for response in responses} == {responses[0].content}
    assert (await client.get(f"/v1/events/{foreign}")).status_code == 401
