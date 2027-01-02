"""Shared fixtures. Tests use their own temporary database on the configured Postgres server."""

import asyncio
import base64
import secrets
import sys
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import httpx
import pytest
import uvicorn
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from pydantic import Field
from pydantic_settings import BaseSettings
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.api.app import create_app
from webhook_relay.clock import SystemClock
from webhook_relay.database import DATABASE_ERRORS, Database, create_engine
from webhook_relay.models import Delivery, Endpoint, Event
from webhook_relay.services.api_keys import ApiKeyService
from webhook_relay.services.customers import CustomerService
from webhook_relay.settings import (
    ApiSettings,
    ConfigurationError,
    DatabaseSettings,
    load_settings,
)

PROJECT_ROOT = Path(__file__).parent.parent
UNAVAILABLE: tuple[type[Exception], ...] = (ConfigurationError, *DATABASE_ERRORS)


@pytest.fixture(scope="session", autouse=True)
def no_gevent() -> Iterator[None]:
    """Importing Locust replaces the sockets of the whole process. No test may do that."""
    yield
    assert not {"locust", "gevent"} & set(sys.modules)


class CiSettings(BaseSettings):
    # GitHub Actions sets CI=true. Missing Postgres is then a failure instead of a skip.
    ci: bool = Field(default=False, validation_alias="CI")


async def run_on_server(settings: DatabaseSettings, statement: str) -> None:
    """Run a statement that cannot be part of a transaction, such as CREATE DATABASE."""
    engine = create_engine(settings)
    try:
        async with engine.connect() as connection:
            autocommit = await connection.execution_options(isolation_level="AUTOCOMMIT")
            await autocommit.execute(text(statement))
    finally:
        await engine.dispose()


@pytest.fixture(scope="session")
def postgres_server() -> DatabaseSettings:
    try:
        settings = load_settings(DatabaseSettings)
        asyncio.run(run_on_server(settings, "SELECT 1"))
    except UNAVAILABLE as error:
        message = f"Postgres is not available ({type(error).__name__}). See README.md."
        if CiSettings().ci:
            pytest.fail(message)
        pytest.skip(message)
    return settings


@pytest.fixture(scope="session")
def empty_database(postgres_server: DatabaseSettings) -> Iterator[DatabaseSettings]:
    """A database without tables, for the migration tests."""
    with temporary_database(postgres_server) as settings:
        yield settings


@pytest.fixture(scope="session")
def database(postgres_server: DatabaseSettings) -> Iterator[DatabaseSettings]:
    """A migrated database shared by all tests. Each test creates its own customers."""
    with temporary_database(postgres_server) as settings:
        command.upgrade(alembic_config(settings), "head")
        yield settings


@pytest.fixture(scope="session")
def template_database(postgres_server: DatabaseSettings) -> Iterator[DatabaseSettings]:
    """A migrated database that no test connects to, so that it can be copied quickly."""
    with temporary_database(postgres_server) as settings:
        command.upgrade(alembic_config(settings), "head")
        yield settings


@pytest.fixture
def own_database(
    postgres_server: DatabaseSettings, template_database: DatabaseSettings
) -> Iterator[DatabaseSettings]:
    """An empty migrated database for one test. Workers would claim deliveries of other tests."""
    with temporary_database(postgres_server, template_database.database_name) as settings:
        yield settings


@contextmanager
def temporary_database(
    server: DatabaseSettings, template: str = "template1"
) -> Iterator[DatabaseSettings]:
    name = f"webhook_relay_test_{secrets.token_hex(6)}"
    asyncio.run(run_on_server(server, f"CREATE DATABASE {name} TEMPLATE {template}"))
    try:
        yield server.model_copy(update={"database_name": name})
    finally:
        asyncio.run(run_on_server(server, f"DROP DATABASE {name} WITH (FORCE)"))


def alembic_config(settings: DatabaseSettings) -> Config:
    config = Config(PROJECT_ROOT / "alembic.ini")
    config.attributes["database_settings"] = settings
    return config


def api_settings(database: DatabaseSettings, **overrides: object) -> ApiSettings:
    """API settings with a new random encryption key, independent of the developer's .env."""
    values: dict[str, object] = {
        **database.model_dump(),
        "encryption_key": base64.b64encode(secrets.token_bytes(32)).decode(),
        **overrides,
    }
    return ApiSettings.model_validate(values)


@asynccontextmanager
async def running_client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """A client for an app whose startup and shutdown really run."""
    # Unexpected errors become responses, as they do behind uvicorn.
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=transport, base_url="http://test") as client,
    ):
        yield client


@asynccontextmanager
async def running_server(app: FastAPI) -> AsyncIterator[int]:
    """The app behind a real uvicorn on a local port, for tests about connections."""
    server = uvicorn.Server(uvicorn.Config(app, port=0, log_config=None, access_log=False))
    serving = asyncio.create_task(server.serve())
    async with asyncio.timeout(5):
        while not server.started:  # noqa: ASYNC110 - uvicorn has no event for this
            await asyncio.sleep(0.01)
    try:
        yield server.servers[0].sockets[0].getsockname()[1]
    finally:
        server.should_exit = True
        await serving


@pytest.fixture
async def client(database: DatabaseSettings) -> AsyncIterator[httpx.AsyncClient]:
    async with running_client(create_app(api_settings(database))) as client:
        yield client


@pytest.fixture
async def sessions(database: DatabaseSettings) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_engine(database)
    yield async_sessionmaker(engine, expire_on_commit=False)
    await engine.dispose()


@dataclass(frozen=True)
class TestCustomer:
    __test__ = False

    id: UUID
    key_id: UUID
    api_key: str = field(repr=False)

    @property
    def auth(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}"}


class FixedClock:
    def now(self) -> datetime:
        return datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


async def register_endpoint(client: httpx.AsyncClient, customer: TestCustomer) -> str:
    body = {"url": "https://example.com/hook"}
    response = await client.post("/v1/endpoints", json=body, headers=customer.auth)
    endpoint_id: str = response.json()["id"]
    return endpoint_id


async def disable_endpoints(
    sessions: async_sessionmaker[AsyncSession], customer: TestCustomer
) -> None:
    """Disable all of them in the table, because the API cannot do it before step 4."""
    async with sessions.begin() as session:
        await session.execute(
            update(Endpoint).where(Endpoint.customer_id == customer.id).values(status="disabled")
        )


async def send_event(
    client: httpx.AsyncClient, customer: TestCustomer, key: str, payload: bytes = b"{}"
) -> httpx.Response:
    headers = {**customer.auth, "Idempotency-Key": key, "Content-Type": "application/json"}
    return await client.post("/v1/events", content=payload, headers=headers)


async def stored_events(
    sessions: async_sessionmaker[AsyncSession], customer: TestCustomer
) -> Sequence[Event]:
    async with sessions() as session:
        return (await session.scalars(select(Event).where(Event.customer_id == customer.id))).all()


async def count_deliveries(
    sessions: async_sessionmaker[AsyncSession], customer: TestCustomer
) -> int:
    query = select(func.count()).where(Delivery.customer_id == customer.id)
    async with sessions() as session:
        return (await session.scalars(query)).one()


async def create_customer(sessions: async_sessionmaker[AsyncSession]) -> TestCustomer:
    customer_id = await CustomerService(Database(sessions), SystemClock()).create("Test customer")
    key = await ApiKeyService(Database(sessions), SystemClock()).create(customer_id)
    return TestCustomer(id=customer_id, key_id=key.id, api_key=key.plaintext)


@pytest.fixture
async def customer(sessions: async_sessionmaker[AsyncSession]) -> TestCustomer:
    return await create_customer(sessions)


@pytest.fixture
async def other_customer(sessions: async_sessionmaker[AsyncSession]) -> TestCustomer:
    return await create_customer(sessions)
