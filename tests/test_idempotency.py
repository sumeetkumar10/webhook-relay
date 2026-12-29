"""One key is one event, whatever else happens. Needs real Postgres locks."""

import asyncio
import hashlib
import logging
from collections.abc import Callable
from uuid import UUID, uuid4

import httpx
import pytest
from conftest import (
    TestCustomer,
    api_settings,
    count_deliveries,
    create_customer,
    disable_endpoints,
    register_endpoint,
    running_client,
    running_server,
    send_event,
    stored_events,
)
from postgres_faults import FreezableProxy
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.api.app import create_app
from webhook_relay.models import Event
from webhook_relay.settings import DatabaseSettings

REPLAYED = "idempotent-replayed"
# The pool allows 15 connections. The others wait for one, which is part of the test.
REQUESTS = 30


async def insert_open_event(
    session: AsyncSession, customer: TestCustomer, payload: bytes = b"{}"
) -> UUID:
    """What another request with the key "key" has done before it commits."""
    event = Event(
        id=uuid4(),
        customer_id=customer.id,
        idempotency_key="key",
        payload=payload,
        payload_sha256=hashlib.sha256(payload).digest(),
    )
    event.created_at = (await session.execute(text("SELECT now()"))).scalar_one()
    session.add(event)
    await session.flush()
    return event.id


async def waiting_backends(sessions: async_sessionmaker[AsyncSession]) -> int:
    query = text(
        "SELECT count(*) FROM pg_stat_activity"
        " WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    async with sessions() as session:
        return int((await session.scalars(query)).one())


async def wait_until(condition: Callable[[], object]) -> None:
    async with asyncio.timeout(5):
        while not condition():  # noqa: ASYNC110 - there is no event to wait for
            await asyncio.sleep(0.01)


async def wait_for_waiting(sessions: async_sessionmaker[AsyncSession], count: int) -> None:
    async with asyncio.timeout(5):
        while await waiting_backends(sessions) != count:  # noqa: ASYNC110 - Postgres has no event
            await asyncio.sleep(0.01)


async def test_concurrent_requests_with_the_same_bytes_create_one_event(
    client: httpx.AsyncClient, sessions: async_sessionmaker[AsyncSession]
) -> None:
    for _ in range(3):
        customer = await create_customer(sessions)
        await register_endpoint(client, customer)
        responses = await asyncio.gather(
            *(send_event(client, customer, "key") for _ in range(REQUESTS))
        )
        assert [response.status_code for response in responses] == [202] * REQUESTS
        assert len({response.content for response in responses}) == 1
        assert sum(REPLAYED not in response.headers for response in responses) == 1
        assert len(await stored_events(sessions, customer)) == 1
        assert await count_deliveries(sessions, customer) == 1


async def test_concurrent_requests_with_different_bytes_accept_one(
    client: httpx.AsyncClient, sessions: async_sessionmaker[AsyncSession]
) -> None:
    for _ in range(3):
        customer = await create_customer(sessions)
        payloads = [str(number).encode() for number in range(REQUESTS)]
        responses = await asyncio.gather(
            *(send_event(client, customer, "key", payload) for payload in payloads)
        )
        statuses = [response.status_code for response in responses]
        assert sorted(statuses) == [202] + [422] * (REQUESTS - 1)
        (event,) = await stored_events(sessions, customer)
        assert event.payload == payloads[statuses.index(202)]


async def test_other_formatting_is_another_body(
    client: httpx.AsyncClient, customer: TestCustomer, sessions: async_sessionmaker[AsyncSession]
) -> None:
    assert (await send_event(client, customer, "key", b'{"a":1}')).status_code == 202
    response = await send_event(client, customer, "key", b'{ "a": 1 }')
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "idempotency_key_reused"
    (event,) = await stored_events(sessions, customer)
    assert event.payload == b'{"a":1}'


async def test_keys_belong_to_one_customer(
    client: httpx.AsyncClient, customer: TestCustomer, other_customer: TestCustomer
) -> None:
    mine = await send_event(client, customer, "key", b"1")
    theirs = await send_event(client, other_customer, "key", b"2")
    upper_case = await send_event(client, customer, "KEY", b"3")
    responses = (mine, theirs, upper_case)
    assert [response.status_code for response in responses] == [202] * 3
    assert len({response.json()["id"] for response in responses}) == 3


async def test_repeat_returns_the_original_after_endpoints_changed(
    client: httpx.AsyncClient, customer: TestCustomer, sessions: async_sessionmaker[AsyncSession]
) -> None:
    for _ in range(2):
        await register_endpoint(client, customer)
    original = await send_event(client, customer, "key")
    assert original.json()["delivery_count"] == 2

    for _ in range(3):
        await register_endpoint(client, customer)
    added = await send_event(client, customer, "key")
    await disable_endpoints(sessions, customer)
    disabled = await send_event(client, customer, "key")

    for repeat in (added, disabled):
        assert (repeat.status_code, repeat.json()) == (202, original.json())
        assert repeat.headers[REPLAYED] == "true"
    assert await count_deliveries(sessions, customer) == 2


@pytest.mark.parametrize("payload", [b"{}", b"[]"], ids=["same-bytes", "other-bytes"])
async def test_waits_for_an_open_request_that_commits(
    client: httpx.AsyncClient,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
    payload: bytes,
) -> None:
    async with sessions.begin() as session:
        event_id = await insert_open_event(session, customer)
        waiting = asyncio.create_task(send_event(client, customer, "key", payload))
        await wait_for_waiting(sessions, 1)
    response = await waiting
    if payload == b"{}":
        assert (response.status_code, response.json()["id"]) == (202, f"evt_{event_id.hex}")
        assert response.headers[REPLAYED] == "true"
    else:
        assert response.status_code == 422
    assert [event.id for event in await stored_events(sessions, customer)] == [event_id]


async def test_waits_for_an_open_request_that_rolls_back(
    client: httpx.AsyncClient, customer: TestCustomer, sessions: async_sessionmaker[AsyncSession]
) -> None:
    await register_endpoint(client, customer)
    async with sessions() as session:
        await insert_open_event(session, customer, b"[]")
        waiting = asyncio.create_task(send_event(client, customer, "key"))
        await wait_for_waiting(sessions, 1)
        await session.rollback()
    response = await waiting
    assert (response.status_code, response.json()["delivery_count"]) == (202, 1)
    assert REPLAYED not in response.headers
    (event,) = await stored_events(sessions, customer)
    assert event.payload == b"{}"


async def test_waiting_too_long(
    database: DatabaseSettings,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    settings = api_settings(database, database_timeout_seconds=0.5)
    async with running_client(create_app(settings)) as client:
        async with sessions() as session:
            await insert_open_event(session, customer)
            response = await send_event(client, customer, "key")
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "service_unavailable"
            await session.rollback()
        await wait_for_waiting(sessions, 0)
        # Postgres could now have finished the request that got 503. It must not.
        assert await stored_events(sessions, customer) == []
        retry = await send_event(client, customer, "key")
    assert retry.status_code == 202
    assert REPLAYED not in retry.headers
    assert len(await stored_events(sessions, customer)) == 1


@pytest.mark.parametrize("other_commits", [True, False], ids=["other-commits", "other-rolls-back"])
async def test_client_that_gives_up_while_waiting_stores_nothing(
    database: DatabaseSettings,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
    caplog: pytest.LogCaptureFixture,
    other_commits: bool,
) -> None:
    """Over a real connection, because uvicorn does not cancel requests of clients that left."""
    caplog.set_level(logging.INFO)
    async with (
        running_server(create_app(api_settings(database, database_timeout_seconds=30))) as port,
        httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", trust_env=False) as client,
    ):
        await register_endpoint(client, customer)
        async with sessions() as session:
            other = await insert_open_event(session, customer)
            waiting = asyncio.create_task(send_event(client, customer, "key"))
            await wait_for_waiting(sessions, 1)
            waiting.cancel()
            await wait_until(lambda: "POST /v1/events 400" in caplog.text)
            await (session.commit() if other_commits else session.rollback())
        await wait_for_waiting(sessions, 0)
        await asyncio.sleep(0.2)  # Time in which a mistake would become visible.
        stored = [event.id for event in await stored_events(sessions, customer)]
        assert stored == ([other] if other_commits else [])
        assert await count_deliveries(sessions, customer) == 0

        retry = await send_event(client, customer, "key")
        assert retry.status_code == 202
        assert (REPLAYED in retry.headers) is other_commits
    assert len(await stored_events(sessions, customer)) == 1
    assert not [record for record in caplog.records if record.levelno >= logging.ERROR]


async def test_answer_to_the_commit_is_lost(
    database: DatabaseSettings,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with FreezableProxy(database).run() as proxy:
        settings = api_settings(
            database,
            database_host="127.0.0.1",
            database_port=proxy.port,
            database_timeout_seconds=0.5,
            shutdown_timeout_seconds=1,
        )
        async with running_client(create_app(settings)) as client:
            await register_endpoint(client, customer)
            proxy.freeze_at_commit_after = b"INSERT INTO events"
            lost = await send_event(client, customer, "key", b'{"n": 1}')
            assert lost.status_code == 503
            proxy.freeze_at_commit_after = None
            proxy.thaw()
            (event,) = await stored_events(sessions, customer)

            retry = await send_event(client, customer, "key", b'{"n": 1}')
    assert retry.status_code == 202
    assert retry.headers[REPLAYED] == "true"
    assert retry.json()["id"] == f"evt_{event.id.hex}"
    assert retry.json()["delivery_count"] == 1
    assert len(await stored_events(sessions, customer)) == 1
    assert await count_deliveries(sessions, customer) == 1
