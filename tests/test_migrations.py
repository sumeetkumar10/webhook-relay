import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.util import CommandError
from conftest import TestCustomer, alembic_config, create_customer, temporary_database
from queue_world import NO_LIMITS, queue_world, retry_policy
from sqlalchemy import Connection, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.clock import SystemClock
from webhook_relay.database import Database, create_engine
from webhook_relay.models import ApiKey, Attempt, Base, Customer, Delivery, Event
from webhook_relay.services.queue import DeliveryQueue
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
) -> UUID:
    """Only the columns of step 1, so that this works on every older schema too."""
    endpoint_id = uuid4()
    async with sessions.begin() as session:
        await session.execute(
            text(
                "INSERT INTO endpoints (id, customer_id, url, status, secret_ciphertext,"
                " secret_key_id, created_at, updated_at) VALUES (:id, :customer_id, :url, :status,"
                " 'unused', 'unused', '2026-01-01Z', '2026-01-01Z')"
            ),
            {"id": endpoint_id, "customer_id": owner.id, "url": url, "status": status},
        )
    return endpoint_id


async def insert_event(
    sessions: async_sessionmaker[AsyncSession],
    customer_id: UUID,
    *,
    key: str = "key",
    sha256: bytes = b"h" * 32,
) -> UUID:
    event_id = uuid4()
    async with sessions.begin() as session:
        session.add(
            Event(
                id=event_id,
                customer_id=customer_id,
                idempotency_key=key,
                payload=b"{}",
                payload_sha256=sha256,
                created_at=NOW,
            )
        )
    return event_id


async def insert_delivery(
    sessions: async_sessionmaker[AsyncSession],
    customer_id: UUID,
    event_id: UUID,
    endpoint_id: UUID,
    **changes: object,
) -> UUID:
    values: dict[str, object] = {
        "id": uuid4(),
        "customer_id": customer_id,
        "event_id": event_id,
        "endpoint_id": endpoint_id,
        "status": "pending",
        "next_attempt_at": NOW,
        "created_at": NOW,
        **changes,
    }
    async with sessions.begin() as session:
        delivery = Delivery(**values)
        session.add(delivery)
    return delivery.id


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


async def test_event_constraints(
    sessions: async_sessionmaker[AsyncSession],
    customer: TestCustomer,
    other_customer: TestCustomer,
) -> None:
    await insert_event(sessions, customer.id, key="k" * 255)
    await insert_event(sessions, other_customer.id, key="k" * 255)
    with pytest.raises(IntegrityError, match="uq_events_customer_id_idempotency_key"):
        await insert_event(sessions, customer.id, key="k" * 255)
    for key in ("", "k" * 256):
        with pytest.raises(IntegrityError, match="ck_events_idempotency_key_length"):
            await insert_event(sessions, customer.id, key=key)
    with pytest.raises(IntegrityError, match="ck_events_payload_sha256_length"):
        await insert_event(sessions, customer.id, sha256=b"h" * 31)
    with pytest.raises(IntegrityError, match="fk_events_customers"):
        await insert_event(sessions, uuid4())


async def test_delivery_constraints(
    sessions: async_sessionmaker[AsyncSession], customer: TestCustomer
) -> None:
    event = await insert_event(sessions, customer.id)
    endpoint = await insert_endpoint(sessions, customer)
    with pytest.raises(IntegrityError, match="ck_deliveries_status"):
        await insert_delivery(sessions, customer.id, event, endpoint, status="queued")
    await insert_delivery(sessions, customer.id, event, endpoint)
    with pytest.raises(IntegrityError, match="uq_deliveries_event_id_endpoint_id"):
        await insert_delivery(sessions, customer.id, event, endpoint)


async def test_delivery_cannot_join_two_customers(
    sessions: async_sessionmaker[AsyncSession], customer: TestCustomer
) -> None:
    other = await create_customer(sessions)
    event = await insert_event(sessions, customer.id)
    endpoint = await insert_endpoint(sessions, customer)
    other_event = await insert_event(sessions, other.id)
    other_endpoint = await insert_endpoint(sessions, other)
    with pytest.raises(IntegrityError, match="fk_deliveries_endpoints"):
        await insert_delivery(sessions, customer.id, event, other_endpoint)
    with pytest.raises(IntegrityError, match="fk_deliveries_events"):
        await insert_delivery(sessions, customer.id, other_event, endpoint)


def test_events_migration_keeps_existing_data(postgres_server: DatabaseSettings) -> None:
    """Up and down on a database that already holds customers, keys and endpoints."""
    with temporary_database(postgres_server) as settings:
        config = alembic_config(settings)
        command.upgrade(config, "0001")
        asyncio.run(fill_step_1_tables(settings))
        before = asyncio.run(step_1_rows(settings))
        assert [len(rows) for rows in before] == [1, 1, 2]
        command.upgrade(config, "0002")
        assert asyncio.run(step_1_rows(settings)) == before
        asyncio.run(fill_step_2_tables(settings))
        command.downgrade(config, "0001")
        assert asyncio.run(step_1_rows(settings)) == before
        assert not {"events", "deliveries"} & table_names(settings)
        command.upgrade(config, "0002")
        assert asyncio.run(step_1_rows(settings)) == before


async def fill_step_1_tables(settings: DatabaseSettings) -> None:
    engine = create_engine(settings)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    customer = await create_customer(sessions)
    await insert_endpoint(sessions, customer)
    await insert_endpoint(sessions, customer, status="disabled")
    await engine.dispose()


async def fill_step_2_tables(settings: DatabaseSettings) -> None:
    engine = create_engine(settings)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions() as session:
        customer_id, endpoint_id = (
            await session.execute(text("SELECT customer_id, id FROM endpoints LIMIT 1"))
        ).one()
    for key in ("first", "second"):
        event_id = await insert_event(sessions, customer_id, key=key)
        # Exactly what the code of step 2 inserted. The model has columns that came later.
        async with sessions.begin() as session:
            await session.execute(
                text(
                    "INSERT INTO deliveries (id, customer_id, event_id, endpoint_id, status,"
                    " next_attempt_at, created_at) VALUES (gen_random_uuid(), :customer_id,"
                    " :event_id, :endpoint_id, 'pending', '2026-01-01Z', '2026-01-01Z')"
                ),
                {"customer_id": customer_id, "event_id": event_id, "endpoint_id": endpoint_id},
            )
    await engine.dispose()


async def step_1_rows(settings: DatabaseSettings) -> list[list[str]]:
    engine = create_engine(settings)
    async with engine.connect() as connection:
        rows = [
            list(await connection.scalars(text(f"SELECT t::text FROM {table} t ORDER BY id")))
            for table in ("customers", "api_keys", "endpoints")
        ]
    await engine.dispose()
    return rows


FINAL = {"next_attempt_at": None, "completed_at": NOW}
LEASE = {"status": "in_flight", "lease_owner": uuid4(), "lease_expires_at": NOW}


@pytest.mark.parametrize(
    "allowed",
    [
        LEASE,
        {"status": "succeeded", **FINAL},
        *(
            {"status": "failed", "failure_reason": reason, **FINAL}
            for reason in ("attempts_exhausted", "secret_error", "gone", "endpoint_disabled")
        ),
        {"attempts_total": 3, "attempts_in_budget": 1, "fence": 2**40},
    ],
)
async def test_allowed_delivery_states(
    sessions: async_sessionmaker[AsyncSession], customer: TestCustomer, allowed: dict[str, object]
) -> None:
    event = await insert_event(sessions, customer.id)
    endpoint = await insert_endpoint(sessions, customer)
    await insert_delivery(sessions, customer.id, event, endpoint, **allowed)


@pytest.mark.parametrize(
    ("constraint", "refused"),
    [
        ("next_attempt_at", {"next_attempt_at": None}),
        ("next_attempt_at", {"status": "succeeded", "completed_at": NOW}),
        ("completed_at", {"completed_at": NOW}),
        ("completed_at", {"status": "succeeded", "next_attempt_at": None}),
        ("lease_owner", {"lease_owner": uuid4()}),
        ("lease_owner", {**LEASE, "lease_owner": None}),
        ("lease_expires_at", {"lease_expires_at": NOW}),
        ("lease_expires_at", {**LEASE, "lease_expires_at": None}),
        ("failure_reason", {"failure_reason": "gone"}),
        ("failure_reason", {"status": "failed", **FINAL}),
        ("failure_reason", {"status": "failed", "failure_reason": "other", **FINAL}),
        ("counters", {"fence": -1}),
        ("counters", {"attempts_total": 1, "attempts_in_budget": 2}),
        ("counters", {"attempts_total": 1, "attempts_in_budget": -1}),
        ("endpoint_generation", {"endpoint_generation": -1}),
    ],
)
async def test_refused_delivery_states(
    sessions: async_sessionmaker[AsyncSession],
    customer: TestCustomer,
    constraint: str,
    refused: dict[str, object],
) -> None:
    event = await insert_event(sessions, customer.id)
    endpoint = await insert_endpoint(sessions, customer)
    with pytest.raises(IntegrityError, match=f"ck_deliveries_{constraint}"):
        await insert_delivery(sessions, customer.id, event, endpoint, **refused)


@pytest.mark.parametrize(
    ("constraint", "refused"),
    [
        ("ck_attempts_attempt_number", {"attempt_number": 0}),
        ("ck_attempts_outcome", {"outcome": "lost", "finished_at": NOW}),
        ("ck_attempts_finished_at", {"finished_at": NOW}),
        ("ck_attempts_duration_ms", {"duration_ms": 1}),
        ("ck_attempts_duration_ms", {"outcome": "succeeded", "finished_at": NOW}),
        ("ck_attempts_error_type", {"error_type": "timeout"}),
        ("ck_attempts_error_type", {"outcome": "crashed", "finished_at": NOW}),
        ("uq_attempts_delivery_id_attempt_number", {}),
        ("fk_attempts_deliveries", {"delivery_id": uuid4()}),
    ],
)
async def test_attempt_constraints(
    sessions: async_sessionmaker[AsyncSession],
    customer: TestCustomer,
    constraint: str,
    refused: dict[str, object],
) -> None:
    event = await insert_event(sessions, customer.id)
    endpoint = await insert_endpoint(sessions, customer)
    delivery = await insert_delivery(sessions, customer.id, event, endpoint)
    valid: dict[str, object] = {
        "delivery_id": delivery,
        "attempt_number": 1,
        "outcome": "in_progress",
        "started_at": NOW,
    }
    async with sessions.begin() as session:
        session.add(Attempt(id=uuid4(), **valid))
    with pytest.raises(IntegrityError, match=constraint):
        async with sessions.begin() as session:
            session.add(Attempt(id=uuid4(), **{**valid, **refused}))


async def test_delivery_indexes_are_partial(sessions: async_sessionmaker[AsyncSession]) -> None:
    query = "SELECT indexdef FROM pg_indexes WHERE tablename = 'deliveries'"
    async with sessions() as session:
        definitions = "\n".join(await session.scalars(text(query)))
    for columns, status in (
        ("endpoint_id, endpoint_generation, next_attempt_at", "pending"),
        ("lease_expires_at", "in_flight"),
        ("customer_id, endpoint_id", "in_flight"),
        ("customer_id, completed_at, id", "failed"),
        ("endpoint_id, completed_at, id", "failed"),
    ):
        assert f"({columns}) WHERE (status = '{status}'::text)" in definitions
    assert "(endpoint_id, next_attempt_at)" not in definitions


async def rows(settings: DatabaseSettings, query: str) -> list[tuple[object, ...]]:
    engine = create_engine(settings)
    async with engine.begin() as connection:
        found = [tuple(row) for row in await connection.execute(text(query))]
    await engine.dispose()
    return found


async def change(settings: DatabaseSettings, statement: str) -> None:
    engine = create_engine(settings)
    async with engine.begin() as connection:
        await connection.execute(text(statement))
    await engine.dispose()


STEP_2_COLUMNS = "id, customer_id, event_id, endpoint_id, status, next_attempt_at, created_at"
STEP_2_DELIVERIES = f"SELECT {STEP_2_COLUMNS} FROM deliveries ORDER BY id"
SCHEMA = (
    "SELECT table_name, column_name, is_nullable, column_default FROM information_schema.columns"
    " WHERE table_schema = 'public' ORDER BY 1, 2"
)


def test_worker_migration_keeps_pending_deliveries(postgres_server: DatabaseSettings) -> None:
    with temporary_database(postgres_server) as settings:
        config = alembic_config(settings)
        command.upgrade(config, "0002")
        asyncio.run(fill_step_1_tables(settings))
        asyncio.run(fill_step_2_tables(settings))
        old_schema = asyncio.run(rows(settings, SCHEMA))
        before = asyncio.run(rows(settings, STEP_2_DELIVERIES))
        assert len(before) == 2

        command.upgrade(config, "0003")
        assert asyncio.run(rows(settings, STEP_2_DELIVERIES)) == before
        added = "SELECT DISTINCT fence, attempts_total, attempts_in_budget, updated_at = created_at"
        assert asyncio.run(rows(settings, f"{added} FROM deliveries")) == [(0, 0, 0, True)]

        # An API that still runs the code of step 2 can go on accepting events.
        insert = f"""INSERT INTO deliveries ({STEP_2_COLUMNS})
            SELECT gen_random_uuid(), d.customer_id, d.event_id, e.id, 'pending', now(), now()
            FROM deliveries d JOIN endpoints e ON e.id <> d.endpoint_id LIMIT 1"""
        asyncio.run(change(settings, insert))
        before = asyncio.run(rows(settings, STEP_2_DELIVERIES))
        assert len(before) == 3

        # Nothing was attempted yet, so the way back is open.
        command.downgrade(config, "0002")
        assert asyncio.run(rows(settings, STEP_2_DELIVERIES)) == before
        assert asyncio.run(rows(settings, SCHEMA)) == old_schema


def test_deliveries_of_step_2_can_be_claimed(postgres_server: DatabaseSettings) -> None:
    async def claim(settings: DatabaseSettings) -> list[tuple[int, int]]:
        async with queue_world(settings, SystemClock()) as world:
            queue = DeliveryQueue(
                Database(world.sessions),
                world.clock,
                worker_id=uuid4(),
                key_id="unused",  # what insert_endpoint stores
                lease_seconds=45,
                retry_policy=retry_policy(),
                limits=NO_LIMITS,
            )
            claimed = await queue.claim(10)
            return [(item.claim.fence, item.claim.attempt_number) for item in claimed or []]

    with temporary_database(postgres_server) as settings:
        config = alembic_config(settings)
        command.upgrade(config, "0002")
        asyncio.run(fill_step_1_tables(settings))
        asyncio.run(fill_step_2_tables(settings))
        command.upgrade(config, "head")
        assert asyncio.run(claim(settings)) == [(1, 1), (1, 1)]


STEP_3_COLUMNS = {
    "endpoints": "id, customer_id, url, status, secret_ciphertext, secret_key_id, last_claimed_at,"
    " created_at, updated_at",
    "deliveries": f"{STEP_2_COLUMNS}, fence, lease_owner, lease_expires_at, attempts_total,"
    " attempts_in_budget, failure_reason, updated_at, completed_at",
    "attempts": "*",
}
STEP_3_ROWS = [f"SELECT {names} FROM {name} ORDER BY id" for name, names in STEP_3_COLUMNS.items()]


async def fill_step_3_tables(settings: DatabaseSettings) -> None:
    """One delivery waits and one has failed. Step 1 left one endpoint disabled."""
    await fill_step_1_tables(settings)
    await fill_step_2_tables(settings)
    failed = "(SELECT min(id::text)::uuid FROM deliveries)"
    for statement in (
        "UPDATE deliveries SET status = 'failed', next_attempt_at = NULL, completed_at = now(),"
        " failure_reason = 'attempts_exhausted', fence = 1, attempts_total = 1,"
        f" attempts_in_budget = 1 WHERE id = {failed}",
        "INSERT INTO attempts (id, delivery_id, attempt_number, outcome, status_code, duration_ms,"
        " error_type, started_at, finished_at) VALUES"
        f" (gen_random_uuid(), {failed}, 1, 'failed', 500, 3, 'http_status', now(), now())",
    ):
        await change(settings, statement)


def test_replay_migration_keeps_existing_data(postgres_server: DatabaseSettings) -> None:
    with temporary_database(postgres_server) as settings:
        config = alembic_config(settings)
        command.upgrade(config, "0003")
        asyncio.run(fill_step_3_tables(settings))
        old_schema = asyncio.run(rows(settings, SCHEMA))
        before = [asyncio.run(rows(settings, query)) for query in STEP_3_ROWS]

        command.upgrade(config, "0004")
        assert [asyncio.run(rows(settings, query)) for query in STEP_3_ROWS] == before
        generations = "SELECT DISTINCT status, generation FROM endpoints ORDER BY status"
        assert asyncio.run(rows(settings, generations)) == [("active", 0), ("disabled", 1)]
        distinct = "SELECT DISTINCT endpoint_generation FROM deliveries"
        assert asyncio.run(rows(settings, distinct)) == [(0,)]

        # Nothing that was stopped is waiting, so the way back is open.
        command.downgrade(config, "0003")
        assert [asyncio.run(rows(settings, query)) for query in STEP_3_ROWS] == before
        assert asyncio.run(rows(settings, SCHEMA)) == old_schema


def test_replay_migration_refuses_to_send_stopped_deliveries(
    postgres_server: DatabaseSettings,
) -> None:
    with temporary_database(postgres_server) as settings:
        config = alembic_config(settings)
        command.upgrade(config, "0004")
        asyncio.run(fill_step_3_tables(settings))
        # Enabled again, so the older worker would send the waiting delivery.
        asyncio.run(change(settings, "UPDATE endpoints SET generation = 1, status = 'active'"))
        contents = [f"SELECT t::text FROM {name} t ORDER BY id" for name in Base.metadata.tables]
        queries = [SCHEMA, "SELECT version_num FROM alembic_version", *contents]
        before = [asyncio.run(rows(settings, query)) for query in queries]
        with pytest.raises(CommandError, match="1 deliveries were stopped"):
            command.downgrade(config, "0003")
        assert [asyncio.run(rows(settings, query)) for query in queries] == before


def test_limits_migration_changes_no_rows(postgres_server: DatabaseSettings) -> None:
    with temporary_database(postgres_server) as settings:
        config = alembic_config(settings)
        command.upgrade(config, "0004")
        asyncio.run(fill_step_3_tables(settings))
        indexes = "SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' ORDER BY 1"
        old_indexes = asyncio.run(rows(settings, indexes))
        contents = [f"SELECT t::text FROM {name} t ORDER BY id" for name in Base.metadata.tables]
        queries = [SCHEMA, *contents]
        before = [asyncio.run(rows(settings, query)) for query in queries]

        command.upgrade(config, "0005")
        assert [asyncio.run(rows(settings, query)) for query in queries] == before
        assert len(asyncio.run(rows(settings, indexes))) == len(old_indexes) + 1

        command.downgrade(config, "0004")
        assert [asyncio.run(rows(settings, query)) for query in queries] == before
        assert asyncio.run(rows(settings, indexes)) == old_indexes


@pytest.mark.parametrize(
    ("statement", "found"),
    [
        (
            "INSERT INTO attempts (id, delivery_id, attempt_number, outcome, started_at)"
            " SELECT gen_random_uuid(), id, 1, 'in_progress', now() FROM deliveries LIMIT 1",
            "Found 1 attempts and 0 deliveries that are not pending",
        ),
        (
            "UPDATE deliveries SET status = 'succeeded', next_attempt_at = NULL,"
            " completed_at = now()",
            "Found 0 attempts and 2 deliveries that are not pending",
        ),
    ],
)
def test_worker_migration_refuses_to_lose_history(
    postgres_server: DatabaseSettings, statement: str, found: str
) -> None:
    with temporary_database(postgres_server) as settings:
        config = alembic_config(settings)
        command.upgrade(config, "0002")
        asyncio.run(fill_step_1_tables(settings))
        asyncio.run(fill_step_2_tables(settings))
        command.upgrade(config, "0003")
        asyncio.run(change(settings, statement))
        contents = [f"SELECT t::text FROM {name} t ORDER BY id" for name in Base.metadata.tables]
        queries = [SCHEMA, "SELECT version_num FROM alembic_version", *contents]
        before = [asyncio.run(rows(settings, query)) for query in queries]
        with pytest.raises(CommandError, match=found):
            command.downgrade(config, "0002")
        assert [asyncio.run(rows(settings, query)) for query in queries] == before
