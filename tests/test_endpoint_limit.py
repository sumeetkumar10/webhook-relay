"""The active endpoint limit must hold when requests race. Needs real Postgres locks."""

import asyncio
import secrets
from collections.abc import AsyncIterator

import pytest
from conftest import TestCustomer, api_settings, create_customer, running_client
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from webhook_relay.api.app import create_app
from webhook_relay.clock import SystemClock
from webhook_relay.crypto import SecretCipher
from webhook_relay.database import Database, create_engine
from webhook_relay.errors import EndpointLimitError
from webhook_relay.models import Endpoint
from webhook_relay.repositories import customers
from webhook_relay.services.endpoints import EndpointService
from webhook_relay.settings import DatabaseSettings
from webhook_relay.url_policy import UrlPolicy

LIMIT = 3
# The default pool allows 15 connections, so every request has its own.
REQUESTS = 15


@pytest.fixture
async def engine(database: DatabaseSettings) -> AsyncIterator[AsyncEngine]:
    engine = create_engine(database)
    yield engine
    await engine.dispose()


def service_on(engine: AsyncEngine) -> EndpointService:
    return EndpointService(
        Database(async_sessionmaker(engine, expire_on_commit=False)),
        SystemClock(),
        SecretCipher(secrets.token_bytes(32)),
        UrlPolicy(frozenset({443}), frozenset()),
        LIMIT,
    )


async def count_endpoints(engine: AsyncEngine, customer: TestCustomer) -> int:
    query = select(func.count()).where(Endpoint.customer_id == customer.id)
    async with engine.connect() as connection:
        return (await connection.scalars(query)).one()


async def test_concurrent_registration_ends_with_exactly_the_limit(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    service = service_on(engine)

    async def open_connection() -> int:
        async with engine.connect() as connection:
            pid = (await connection.execute(text("SELECT pg_backend_pid(), pg_sleep(0.2)"))).one()
            return int(pid[0])

    # Open every connection first, so that the registrations really start together.
    pids = await asyncio.gather(*(open_connection() for _ in range(REQUESTS)))
    assert len(set(pids)) == REQUESTS

    for _ in range(5):
        customer = await create_customer(sessions)
        results = await asyncio.gather(
            *(service.register(customer.id, "https://example.com/") for _ in range(REQUESTS)),
            return_exceptions=True,
        )
        refused = [result for result in results if isinstance(result, EndpointLimitError)]
        assert len(refused) == REQUESTS - LIMIT
        assert await count_endpoints(engine, customer) == LIMIT


async def test_registration_waits_for_an_open_one(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], customer: TestCustomer
) -> None:
    """The same race, forced: the last free place is taken but not committed yet."""
    service = service_on(engine)
    for _ in range(LIMIT):
        await service.register(customer.id, "https://example.com/")
    async with sessions.begin() as session:
        await session.execute(
            update(Endpoint).where(Endpoint.customer_id == customer.id).values(status="disabled")
        )

    async with sessions.begin() as session:
        await customers.lock(session, customer.id)
        await session.execute(
            update(Endpoint).where(Endpoint.customer_id == customer.id).values(status="active")
        )
        waiting = asyncio.create_task(service.register(customer.id, "https://example.com/"))
        done, _ = await asyncio.wait({waiting}, timeout=0.3)
        assert not done
    with pytest.raises(EndpointLimitError):
        await waiting


async def test_limit_response_and_other_customers(
    database: DatabaseSettings, customer: TestCustomer, other_customer: TestCustomer
) -> None:
    app = create_app(api_settings(database, max_active_endpoints=1))
    body = {"url": "https://example.com/"}
    async with running_client(app) as client:
        first = await client.post("/v1/endpoints", json=body, headers=customer.auth)
        second = await client.post("/v1/endpoints", json=body, headers=customer.auth)
        other = await client.post("/v1/endpoints", json=body, headers=other_customer.auth)
    assert (first.status_code, second.status_code, other.status_code) == (201, 409, 201)
    assert second.json()["error"]["code"] == "endpoint_limit_reached"


async def test_disabled_endpoints_do_not_count(
    engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession], customer: TestCustomer
) -> None:
    service = service_on(engine)
    for _ in range(LIMIT):
        await service.register(customer.id, "https://example.com/")
    async with sessions.begin() as session:
        await session.execute(
            update(Endpoint).where(Endpoint.customer_id == customer.id).values(status="disabled")
        )
    await service.register(customer.id, "https://example.com/")
    assert await count_endpoints(engine, customer) == LIMIT + 1
