import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from alembic import command
from conftest import TestCustomer, alembic_config
from sqlalchemy import Connection, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.database import create_engine
from webhook_relay.models import ApiKey, Base, Customer, Endpoint
from webhook_relay.settings import DatabaseSettings

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def table_names(settings: DatabaseSettings) -> set[str]:
    def names(connection: Connection) -> Sequence[str]:
        return inspect(connection).get_table_names()

    async def read() -> set[str]:
        engine = create_engine(settings)
        try:
            async with engine.connect() as connection:
                return set(await connection.run_sync(names))
        finally:
            await engine.dispose()

    return asyncio.run(read())


def test_up_down_and_up_again(empty_database: DatabaseSettings) -> None:
    config = alembic_config(empty_database)
    expected = set(Base.metadata.tables) | {"alembic_version"}
    assert table_names(empty_database) == set()

    command.upgrade(config, "head")
    assert table_names(empty_database) == expected

    command.downgrade(config, "base")
    assert table_names(empty_database) == {"alembic_version"}

    command.upgrade(config, "head")
    assert table_names(empty_database) == expected


def test_models_match_migrations(database: DatabaseSettings) -> None:
    command.check(alembic_config(database))


async def insert_customer(sessions: async_sessionmaker[AsyncSession], name: str) -> None:
    async with sessions.begin() as session:
        session.add(Customer(id=uuid4(), name=name, created_at=NOW))


async def insert_key(sessions: async_sessionmaker[AsyncSession], owner: TestCustomer) -> None:
    async with sessions.begin() as session:
        key = ApiKey(id=uuid4(), customer_id=owner.id, key_hash=b"x" * 31, display_prefix="whr_")
        key.created_at = NOW
        session.add(key)


async def insert_endpoint(
    sessions: async_sessionmaker[AsyncSession],
    owner: TestCustomer,
    *,
    url: str = "https://example.com",
    status: str = "active",
) -> None:
    async with sessions.begin() as session:
        session.add(
            Endpoint(
                id=uuid4(),
                customer_id=owner.id,
                url=url,
                status=status,
                secret_ciphertext=b"unused",
                secret_key_id="unused",
                created_at=NOW,
                updated_at=NOW,
            )
        )


async def test_customer_name_constraint(sessions: async_sessionmaker[AsyncSession]) -> None:
    # 200 characters that take 400 bytes: the limit counts characters.
    await insert_customer(sessions, "é" * 200)
    for name in ("", "n" * 201):
        with pytest.raises(IntegrityError, match="ck_customers_name_length"):
            await insert_customer(sessions, name)


async def test_key_hash_constraint(
    sessions: async_sessionmaker[AsyncSession], customer: TestCustomer
) -> None:
    with pytest.raises(IntegrityError, match="ck_api_keys_key_hash_length"):
        await insert_key(sessions, customer)


async def test_endpoint_constraints(
    sessions: async_sessionmaker[AsyncSession], customer: TestCustomer
) -> None:
    await insert_endpoint(sessions, customer, url="u" * 2048, status="disabled")
    with pytest.raises(IntegrityError, match="ck_endpoints_url_length"):
        await insert_endpoint(sessions, customer, url="u" * 2049)
    with pytest.raises(IntegrityError, match="ck_endpoints_status"):
        await insert_endpoint(sessions, customer, status="paused")


async def test_active_endpoint_index_is_partial(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    query = "SELECT indexdef FROM pg_indexes WHERE indexname = 'ix_endpoints_customer_id_active'"
    async with sessions() as session:
        definition = (await session.execute(text(query))).scalar_one()
    assert "(customer_id) WHERE (status = 'active'::text)" in definition
