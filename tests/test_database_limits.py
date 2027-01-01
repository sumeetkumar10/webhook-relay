"""API requests must end in a known time when Postgres does not answer."""

import asyncio
import time
from collections.abc import AsyncIterator

import httpx
import pytest
from alembic import command
from conftest import TestCustomer, alembic_config, api_settings, running_client
from postgres_faults import FreezableProxy
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.api.app import create_app
from webhook_relay.repositories import customers
from webhook_relay.settings import ApiSettings, DatabaseSettings

LIMIT = 0.5
# One transaction checks the API key and one does the work. The rest is room for a slow machine.
LONGEST_REQUEST = 2 * LIMIT + 0.5
BODY = {"url": "https://example.com/hook"}


@pytest.fixture
async def proxy(database: DatabaseSettings) -> AsyncIterator[FreezableProxy]:
    async with FreezableProxy(database).run() as proxy:
        yield proxy


@pytest.fixture
async def client_with_limit(database: DatabaseSettings) -> AsyncIterator[httpx.AsyncClient]:
    settings = api_settings(database, database_timeout_seconds=LIMIT)
    async with running_client(create_app(settings)) as client:
        yield client


def settings_through(proxy: FreezableProxy, database: DatabaseSettings) -> ApiSettings:
    return api_settings(
        database,
        database_host="127.0.0.1",
        database_port=proxy.port,
        database_timeout_seconds=LIMIT,
        shutdown_timeout_seconds=1,
    )


async def request_in_time(
    client: httpx.AsyncClient, method: str, customer: TestCustomer
) -> httpx.Response:
    json = BODY if method == "POST" else None
    started = time.monotonic()
    request = asyncio.create_task(
        client.request(method, "/v1/endpoints", json=json, headers=customer.auth)
    )
    await asyncio.wait({request}, timeout=LONGEST_REQUEST)
    assert request.done(), f"{method} still hangs after {time.monotonic() - started:.1f}s"
    return request.result()


async def other_backends(sessions: async_sessionmaker[AsyncSession]) -> set[int]:
    query = text(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database()"
        " AND backend_type = 'client backend' AND pid <> pg_backend_pid()"
    )
    async with sessions() as session:
        return set((await session.scalars(query)).all())


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_request_ends_when_postgres_hangs(
    proxy: FreezableProxy, database: DatabaseSettings, customer: TestCustomer, method: str
) -> None:
    async with running_client(create_app(settings_through(proxy, database))) as client:
        assert (await request_in_time(client, "GET", customer)).status_code == 200
        proxy.freeze()
        try:
            response = await request_in_time(client, method, customer)
        finally:
            proxy.thaw()
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "service_unavailable"


async def test_hung_connection_is_discarded(
    proxy: FreezableProxy,
    database: DatabaseSettings,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with running_client(create_app(settings_through(proxy, database))) as client:
        before = await other_backends(sessions)
        await request_in_time(client, "GET", customer)
        await request_in_time(client, "GET", customer)
        hung = await other_backends(sessions) - before
        assert len(hung) == 1

        proxy.freeze()
        assert (await request_in_time(client, "GET", customer)).status_code == 503
        proxy.thaw()
        assert (await request_in_time(client, "GET", customer)).status_code == 200
        async with asyncio.timeout(5):
            while hung & await other_backends(sessions):  # noqa: ASYNC110 - Postgres has no event
                await asyncio.sleep(0.05)
        assert (await request_in_time(client, "GET", customer)).status_code == 200


async def test_limit_covers_a_query_that_waits_for_a_lock(
    client_with_limit: httpx.AsyncClient,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with sessions.begin() as session:
        await customers.lock(session, customer.id)
        response = await request_in_time(client_with_limit, "POST", customer)
        assert response.status_code == 503
    listed = await client_with_limit.get("/v1/endpoints", headers=customer.auth)
    assert listed.json() == {"endpoints": [], "next_cursor": None}


async def test_limit_covers_waiting_for_a_connection(
    proxy: FreezableProxy, database: DatabaseSettings, customer: TestCustomer
) -> None:
    """More requests than the pool has connections. The rest wait for one, but not longer."""
    async with running_client(create_app(settings_through(proxy, database))) as client:
        await request_in_time(client, "GET", customer)
        proxy.freeze()
        responses = await asyncio.gather(
            *(request_in_time(client, "GET", customer) for _ in range(25))
        )
        assert {response.status_code for response in responses} == {503}
        proxy.thaw()
        assert (await client.get("/healthz")).status_code == 200


async def test_answer_to_the_commit_is_lost(
    proxy: FreezableProxy, database: DatabaseSettings, customer: TestCustomer
) -> None:
    """The endpoint exists although the client got 503. PLAN.md section 5 tells clients to look."""
    async with running_client(create_app(settings_through(proxy, database))) as client:
        proxy.freeze_at_commit_after = b"INSERT INTO endpoints"
        response = await request_in_time(client, "POST", customer)
        assert response.status_code == 503
        assert "whsec_" not in response.text
        proxy.freeze_at_commit_after = None
        proxy.thaw()
        listed = await request_in_time(client, "GET", customer)
    assert [endpoint["url"] for endpoint in listed.json()["endpoints"]] == [BODY["url"]]


async def test_migrations_have_no_limit(
    database: DatabaseSettings,
    sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("WEBHOOK_RELAY_DATABASE_TIMEOUT_SECONDS", "0.1")
    async with sessions.begin() as session:
        await session.execute(text("LOCK TABLE alembic_version IN ACCESS EXCLUSIVE MODE"))
        migration = asyncio.create_task(
            asyncio.to_thread(command.upgrade, alembic_config(database), "head")
        )
        done, _ = await asyncio.wait({migration}, timeout=1)
        assert not done
    await migration
