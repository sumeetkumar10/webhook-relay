"""When Postgres is the problem, clients get 503. Our own mistakes stay 500."""

import asyncio
from uuid import UUID

import httpx
import pytest
from conftest import TestCustomer, api_settings, running_client
from postgres_faults import unreachable_database
from sqlalchemy import text
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.api.app import create_app
from webhook_relay.database import Database
from webhook_relay.repositories import customers, endpoints
from webhook_relay.url_policy import UrlPolicy

UNAVAILABLE = {
    "error": {
        "code": "service_unavailable",
        "message": "The service is temporarily unavailable",
    }
}
BODY = {"url": "https://example.com/hook"}


async def test_postgres_down() -> None:
    headers = {"Authorization": "Bearer any-key"}
    async with running_client(create_app(api_settings(unreachable_database()))) as client:
        for response in (
            await client.get("/v1/endpoints", headers=headers),
            await client.get(f"/v1/endpoints/ep_{'0' * 32}", headers=headers),
            await client.post("/v1/endpoints", json=BODY, headers=headers),
            await client.get(f"/v1/deliveries/dlv_{'0' * 32}", headers=headers),
            await client.get("/v1/deliveries?status=failed", headers=headers),
            await client.patch(
                f"/v1/endpoints/ep_{'0' * 32}", json={"status": "disabled"}, headers=headers
            ),
            await client.post(f"/v1/deliveries/dlv_{'0' * 32}/replay", headers=headers),
            await client.post(f"/v1/endpoints/ep_{'0' * 32}/replay-failed", headers=headers),
        ):
            assert (response.status_code, response.json()) == (503, UNAVAILABLE)
        # Without a key there is nothing to look up.
        assert (await client.get("/v1/endpoints")).status_code == 401


async def test_connection_dropped_during_a_request(
    client: httpx.AsyncClient,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    """Postgres ends the connection while a registration waits for the customer lock."""
    waiting_backend = text(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
        " WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    async with sessions.begin() as session:
        await customers.lock(session, customer.id)
        request = asyncio.create_task(
            client.post("/v1/endpoints", json=BODY, headers=customer.auth)
        )
        async with asyncio.timeout(5):
            while not (await session.scalars(waiting_backend)).all():
                # Statistics are cached until the transaction ends, unless they are cleared.
                await session.execute(text("SELECT pg_stat_clear_snapshot()"))
                await asyncio.sleep(0.01)
        response = await request
    assert (response.status_code, response.json()) == (503, UNAVAILABLE)
    # The next request gets a new connection, and nothing was stored.
    listed = await client.get("/v1/endpoints", headers=customer.auth)
    assert (listed.status_code, listed.json()) == (200, {"endpoints": [], "next_cursor": None})


async def test_constraint_error_stays_500(
    client: httpx.AsyncClient, customer: TestCustomer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(UrlPolicy, "normalise", lambda _, url: url)
    long_url = {"url": "https://example.com/" + "p" * 2048}
    response = await client.post("/v1/endpoints", json=long_url, headers=customer.auth)
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"


async def test_programming_error_stays_500(
    client: httpx.AsyncClient, customer: TestCustomer, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(session: AsyncSession, _: UUID, **__: object) -> None:
        await session.execute(text("SELECT no_such_column FROM endpoints"))

    monkeypatch.setattr(endpoints, "list_for_customer", broken)
    assert (await client.get("/v1/endpoints", headers=customer.auth)).status_code == 500


async def test_failed_transaction_is_rolled_back(
    customer: TestCustomer, sessions: async_sessionmaker[AsyncSession]
) -> None:
    async def rename_and_fail(session: AsyncSession) -> None:
        await session.execute(
            text("UPDATE customers SET name = 'changed' WHERE id = :id"), {"id": customer.id}
        )
        await session.execute(text("SELECT no_such_column FROM customers"))

    with pytest.raises(ProgrammingError):
        await Database(sessions).transaction(rename_and_fail)
    async with sessions() as session:
        name = await session.scalar(
            text("SELECT name FROM customers WHERE id = :id"), {"id": customer.id}
        )
    assert name == "Test customer"
