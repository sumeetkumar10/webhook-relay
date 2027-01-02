import asyncio
from collections import Counter
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any
from uuid import UUID

import pytest
from conftest import api_settings, create_customer, running_client, send_event
from queue_world import (
    LEASE_SECONDS,
    NO_LIMITS,
    ManualClock,
    QueueWorld,
    claim_one,
    queue_world,
)
from sqlalchemy import TextClause, text, update

from webhook_relay.api.app import create_app
from webhook_relay.crypto import SecretCipher
from webhook_relay.models import Customer, Endpoint
from webhook_relay.repositories import queue as sql
from webhook_relay.settings import DatabaseSettings


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
async def world(own_database: DatabaseSettings, clock: ManualClock) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, clock) as world:
        yield world


async def test_claim_starts_an_attempt_with_a_lease(world: QueueWorld, clock: ManualClock) -> None:
    _, endpoint_id, (delivery_id,) = await world.new_target()
    claimed = await claim_one(world.queue())
    row = await world.delivery(delivery_id)
    assert claimed.claim == sql.Claim(delivery_id, fence=1, attempt_number=1, attempt_in_budget=1)
    assert (claimed.event_id, claimed.endpoint_id) == (row.event_id, endpoint_id)
    assert (claimed.url, claimed.payload) == ("https://customer.example/", b"{}")
    assert world.cipher.decrypt(claimed.secret, endpoint_id) == world.secrets[endpoint_id]
    assert (row.status, row.fence, row.attempts_total, row.attempts_in_budget) == (
        *("in_flight", 1, 1, 1),
    )
    assert row.lease_owner is not None
    assert row.lease_expires_at == clock.now() + timedelta(seconds=LEASE_SECONDS)
    assert claimed.lease_expires_at == row.lease_expires_at
    (attempt,) = await world.attempts(delivery_id)
    assert (attempt.outcome, attempt.attempt_number) == ("in_progress", 1)
    assert attempt.started_at == clock.now()


async def test_several_workers_never_hold_the_same_delivery(world: QueueWorld) -> None:
    expected: list[UUID] = []
    for _ in range(4):
        customer_id = await world.customer()
        for _ in range(2):
            expected += await world.deliveries(await world.endpoint(customer_id), 25)
    claimed: list[UUID] = []

    async def work() -> None:
        queue = world.queue()
        empty = 0
        while empty < 5:
            batch = await queue.claim(3)
            claimed.extend(item.claim.delivery_id for item in batch or [])
            empty = 0 if batch else empty + 1

    await asyncio.gather(*(work() for _ in range(6)))
    assert Counter(claimed) == Counter(expected)


async def claims_by_owner(world: QueueWorld, owners: dict[UUID, str], rounds: int) -> str:
    queue = world.queue()
    order = ""
    for _ in range(rounds):
        # The clock stands still between claims in a burst. The turns must work anyway.
        for item in await queue.claim(2) or []:
            order += owners[item.endpoint_id]
        world.clock.advance(1)  # type: ignore[attr-defined]
    return order


async def test_customers_take_turns(world: QueueWorld) -> None:
    _, busy, _ = await world.new_target(50)
    _, quiet, _ = await world.new_target(3)
    order = await claims_by_owner(world, {busy: "b", quiet: "q"}, 5)
    assert order in {"bbqqbbqbb", "qqbbqbbbb"}


async def test_new_customer_goes_first(world: QueueWorld) -> None:
    _, busy, _ = await world.new_target(50)
    owners = {busy: "b"}
    assert await claims_by_owner(world, owners, 2) == "bbbb"
    _, new, _ = await world.new_target()
    owners[new] = "n"
    assert await claims_by_owner(world, owners, 2) == "nbb"


async def test_new_endpoint_goes_first(world: QueueWorld) -> None:
    customer_id, busy, _ = await world.new_target(50)
    owners = {busy: "b"}
    assert await claims_by_owner(world, owners, 2) == "bbbb"
    new = await world.endpoint(customer_id)
    owners[new] = "n"
    await world.deliveries(new, 3)
    assert await claims_by_owner(world, owners, 4) == "nnbbnbb"


async def test_oldest_first_and_never_more_than_asked(world: QueueWorld) -> None:
    _, _, expected = await world.new_target(7)
    queue = world.queue()
    batches = [await queue.claim(limit) for limit in (1, 4, 10)]
    claimed = [[item.claim.delivery_id for item in batch or []] for batch in batches]
    assert [len(batch) for batch in claimed] == [1, 4, 2]
    # The rows of one batch come back in any order.
    assert set(claimed[0]) == set(expected[:1])
    assert set(claimed[1]) == set(expected[1:5])
    assert set(claimed[2]) == set(expected[5:])


async def test_what_is_not_claimed(world: QueueWorld, clock: ManualClock) -> None:
    customer_id = await world.customer()
    other_cipher = SecretCipher(b"o" * 32)
    disabled = await world.endpoint(customer_id, status="disabled")
    other_key = await world.endpoint(customer_id, cipher=other_cipher)
    later = await world.endpoint(customer_id)
    await world.deliveries(disabled)
    (waiting,) = await world.deliveries(other_key)
    await world.deliveries(later, due_in=5)
    queue = world.queue()
    before = await world.rows(waiting)
    assert await queue.claim(10) is None
    # No turn is used up for a customer who has nothing that this worker can send.
    async with world.sessions() as session:
        customer = await session.get_one(Customer, customer_id)
        assert customer.last_claimed_at is None
    assert await queue.count_endpoints_with_other_key() == 1
    assert await world.rows(waiting) == before

    clock.advance(5)
    assert (await claim_one(queue)).endpoint_id == later
    # It waited for a worker with the right key.
    assert (await claim_one(world.queue(cipher=other_cipher))).endpoint_id == other_key


async def test_older_generation_is_never_claimed(world: QueueWorld) -> None:
    """Whether the endpoint is disabled or already active again."""
    customer_id = await world.customer()
    endpoint_id = await world.endpoint(customer_id)
    old = await world.deliveries(endpoint_id, 3)
    before = [await world.rows(delivery_id) for delivery_id in old]
    queue = world.queue()
    for status in ("disabled", "active"):
        async with world.sessions.begin() as session:
            await session.execute(update(Endpoint).values(status=status, generation=1))
        assert await queue.claim(10) is None
    # What was created since is delivered, although older deliveries are still waiting.
    (new,) = await world.deliveries(endpoint_id)
    assert [item.claim.delivery_id for item in await queue.claim(10) or []] == [new]
    assert [await world.rows(delivery_id) for delivery_id in old] == before


SHORT = 1.0  # a claim that waits for a lock takes the whole database timeout of 5 seconds


async def test_locked_customer_is_skipped(world: QueueWorld) -> None:
    first, _, _ = await world.new_target()
    _, free, _ = await world.new_target()
    async with world.sessions.begin() as session:
        await session.execute(
            text("SELECT 1 FROM customers WHERE id = :id FOR NO KEY UPDATE"), {"id": first}
        )
        async with asyncio.timeout(SHORT):
            assert (await claim_one(world.queue())).endpoint_id == free
            assert await world.queue().claim(1) is None


async def test_locked_endpoint_is_skipped(world: QueueWorld) -> None:
    customer_id, first, _ = await world.new_target()
    second = await world.endpoint(customer_id)
    await world.deliveries(second)
    async with world.sessions.begin() as session:
        await session.execute(
            text("SELECT 1 FROM endpoints WHERE id = :id FOR NO KEY UPDATE"), {"id": first}
        )
        async with asyncio.timeout(SHORT):
            assert (await claim_one(world.queue())).endpoint_id == second
            # The search sees the locked one, so the turn is used, but nothing is claimed.
            assert await world.queue().claim(1) == []


async def test_locked_delivery_is_skipped(world: QueueWorld) -> None:
    _, _, (first, second) = await world.new_target(2)
    async with world.sessions.begin() as session:
        await session.execute(
            text("SELECT 1 FROM deliveries WHERE id = :id FOR UPDATE"), {"id": first}
        )
        async with asyncio.timeout(SHORT):
            assert (await claim_one(world.queue())).claim.delivery_id == second


async def test_empty_turn_passes_the_turn_on(world: QueueWorld, clock: ManualClock) -> None:
    customer_id, _, (delivery_id,) = await world.new_target()
    async with world.sessions.begin() as session:
        await session.execute(
            text("SELECT 1 FROM deliveries WHERE id = :id FOR UPDATE"), {"id": delivery_id}
        )
        assert await world.queue().claim(1) == []
    async with world.sessions() as session:
        assert (await session.get_one(Customer, customer_id)).last_claimed_at == clock.now()


async def test_claiming_does_not_block_new_events(own_database: DatabaseSettings) -> None:
    """The claim transaction is stopped halfway, with all its locks held."""
    async with (
        queue_world(own_database, ManualClock()) as world,
        running_client(create_app(api_settings(own_database))) as client,
    ):
        customer = await create_customer(world.sessions)
        endpoint_id = await world.endpoint(customer.id)
        await world.deliveries(endpoint_id, 2)
        now, key_id = world.clock.now(), world.cipher.key_id
        async with world.sessions.begin() as session:
            assert await sql.lock_next_customer(session, key_id, NO_LIMITS, now) == customer.id
            endpoint = await sql.lock_next_endpoint(session, customer.id, key_id, NO_LIMITS, now)
            assert endpoint is not None
            await session.execute(update(Endpoint).values(last_claimed_at=now))
            await session.execute(update(Customer).values(last_claimed_at=now))
            async with asyncio.timeout(SHORT):
                response = await send_event(client, customer, "key")
        assert (response.status_code, response.json()["delivery_count"]) == (202, 1)


@pytest.mark.parametrize(
    ("statement", "index"),
    [
        (sql.LOCK_NEXT_CUSTOMER, "ix_deliveries_endpoint_id_generation_next_attempt_at_pending"),
        (sql.LOCK_NEXT_ENDPOINT, "ix_deliveries_endpoint_id_generation_next_attempt_at_pending"),
        (sql.LOCK_NEXT_CUSTOMER, "ix_deliveries_customer_id_endpoint_id_in_flight"),
        (sql.LOCK_NEXT_ENDPOINT, "ix_deliveries_customer_id_endpoint_id_in_flight"),
        (sql.COUNT_ENDPOINT_IN_FLIGHT, "ix_deliveries_customer_id_endpoint_id_in_flight"),
        (sql.COUNT_CUSTOMER_IN_FLIGHT, "ix_deliveries_customer_id_endpoint_id_in_flight"),
        (sql.CLAIM_DUE, "ix_deliveries_endpoint_id_generation_next_attempt_at_pending"),
        (sql.LOCK_EXPIRED, "ix_deliveries_lease_expires_at_in_flight"),
        (sql.STOP_STALE, "ix_deliveries_endpoint_id_generation_next_attempt_at_pending"),
    ],
)
async def test_queries_can_always_use_the_partial_indexes(
    world: QueueWorld, statement: TextClause, index: str
) -> None:
    """Also with a generic plan, which Postgres may choose once a statement is prepared."""
    names = sorted(statement.compile().params)
    types = {
        **dict.fromkeys(("now", "lease_expires_at"), "timestamptz"),
        **dict.fromkeys(("customer_id", "endpoint_id", "worker_id"), "uuid"),
        **dict.fromkeys(("limit", "generation", "endpoint_limit", "customer_limit"), "bigint"),
        "key_id": "text",
    }
    query = statement.text
    for number, name in enumerate(names, 1):
        query = query.replace(f":{name}", f"${number}")
    async with world.sessions() as session:
        connection = await session.connection()
        await connection.exec_driver_sql("SET LOCAL plan_cache_mode = force_generic_plan")
        # Tables in tests are tiny. This asks whether the index can be used at all.
        await connection.exec_driver_sql("SET LOCAL enable_seqscan = off")
        declared = ", ".join(types[name] for name in names)
        await connection.exec_driver_sql(f"PREPARE q ({declared}) AS {query}")
        nulls = ", ".join("NULL" for _ in names)
        plan = "\n".join(
            (await connection.exec_driver_sql(f"EXPLAIN EXECUTE q ({nulls})")).scalars()
        )
        await connection.exec_driver_sql("DEALLOCATE q")
    assert index in plan
    assert "Seq Scan on deliveries" not in plan


@pytest.mark.parametrize("endpoints", [2, 30])
async def test_searches_read_the_index_and_not_the_backlog(
    world: QueueWorld, endpoints: int
) -> None:
    """With real statistics and every plan allowed, unlike above.

    One endpoint has a large backlog, and a disable stops it. The searches look at every endpoint.
    Reading the whole backlog for that would get slower and slower, up to the database timeout. How
    many endpoints there are matters, because Postgres prefers another plan for a few than for many.
    """
    customer_id = await world.customer()
    backlog, *others = [await world.endpoint(customer_id) for _ in range(endpoints)]
    await world.deliveries(others[0], 5)
    now, count = world.clock.now(), 20_000
    async with world.sessions.begin() as session:
        await session.execute(
            text(
                "INSERT INTO events (id, customer_id, idempotency_key, payload, payload_sha256,"
                " created_at) SELECT gen_random_uuid(), :customer_id, 'k' || i, '{}',"
                " decode(repeat('00', 32), 'hex'), now() FROM generate_series(1, :count) i"
            ),
            {"customer_id": customer_id, "count": count},
        )
        await session.execute(
            text(
                "INSERT INTO deliveries (id, customer_id, event_id, endpoint_id, status,"
                " next_attempt_at, created_at) SELECT gen_random_uuid(), customer_id, id,"
                " :endpoint_id, 'pending', '2026-01-01Z', now() FROM events"
                " WHERE idempotency_key LIKE 'k%'"
            ),
            {"endpoint_id": backlog},
        )
        await session.execute(update(Endpoint).values(generation=1))
        await session.execute(
            text("UPDATE deliveries SET endpoint_generation = 1 WHERE endpoint_id <> :id"),
            {"id": backlog},
        )
        await session.execute(text("ANALYZE"))

    key_id = world.cipher.key_id
    # First with the backlog still current, which is how a busy endpoint looks. Then stopped.
    for generation in (1, 0):
        async with world.sessions.begin() as session:
            await session.execute(
                text("UPDATE deliveries SET endpoint_generation = :g WHERE endpoint_id = :id"),
                {"g": generation, "id": backlog},
            )
            await session.execute(text("ANALYZE"))
        claim: dict[str, object] = {"now": now, "key_id": key_id, "endpoint_limit": 5}
        assert await rows_read(world, sql.LOCK_NEXT_CUSTOMER, customer_limit=20, **claim) < 1000
        claim["customer_id"] = customer_id
        assert await rows_read(world, sql.LOCK_NEXT_ENDPOINT, **claim) < 1000
        other = {"now": now, "key_id": "other"}
        assert await rows_read(world, sql.COUNT_ENDPOINTS_WITH_OTHER_KEY, **other) < 1000
    # The update may read a small table once, to find the rows of its batch.
    assert await rows_read(world, sql.STOP_STALE, now=now, limit=500) < 1.1 * count
    # Almost every sweep finds nothing, and then has looked at every endpoint.
    async with world.sessions.begin() as session:
        await session.execute(text("UPDATE deliveries SET endpoint_generation = 1"))
        await session.execute(text("ANALYZE"))
    assert await rows_read(world, sql.STOP_STALE, now=now, limit=500) < 1000


async def rows_read(world: QueueWorld, statement: TextClause, **parameters: object) -> float:
    """How many rows of deliveries a statement looks at. It is rolled back."""

    def count(plan: dict[str, Any]) -> float:  # Any, because this is JSON
        own = 0.0
        if plan.get("Relation Name") == "deliveries" and "Scan" in plan["Node Type"]:
            seen = plan["Actual Rows"] + plan.get("Rows Removed by Filter", 0)
            own = seen * plan["Actual Loops"]
        return own + sum(count(child) for child in plan.get("Plans", []))

    explain = text(f"EXPLAIN (ANALYZE, FORMAT JSON) {statement.text}").bindparams(
        *statement._bindparams.values()
    )
    async with world.sessions() as session:
        plan = (await session.scalars(explain, parameters)).one()
        await session.rollback()
    return count(plan[0]["Plan"])


async def test_counting_reads_only_what_is_in_flight(world: QueueWorld) -> None:
    """Beside many finished deliveries, with real statistics and every plan allowed."""
    customer_id, endpoint_id, _ = await world.new_target(30)
    queue = world.queue()
    assert len(await queue.claim(5) or []) == 5
    async with world.sessions.begin() as session:
        for statement in (
            "INSERT INTO events (id, customer_id, idempotency_key, payload, payload_sha256,"
            " created_at) SELECT gen_random_uuid(), :customer_id, 'k' || i, '{}',"
            " decode(repeat('00', 32), 'hex'), now() FROM generate_series(1, 20000) i",
            "INSERT INTO deliveries (id, customer_id, event_id, endpoint_id, status, created_at,"
            " completed_at) SELECT gen_random_uuid(), :customer_id, id, :endpoint_id, 'succeeded',"
            " now(), now() FROM events WHERE idempotency_key LIKE 'k%'",
        ):
            names = {"customer_id": customer_id, "endpoint_id": endpoint_id}
            used = {name: value for name, value in names.items() if f":{name}" in statement}
            await session.execute(text(statement), used)
        await session.execute(text("ANALYZE"))
    one = {"customer_id": customer_id, "endpoint_id": endpoint_id}
    assert await rows_read(world, sql.COUNT_ENDPOINT_IN_FLIGHT, **one) == 5
    assert await rows_read(world, sql.COUNT_CUSTOMER_IN_FLIGHT, customer_id=customer_id) == 5
    search = {"now": world.clock.now(), "key_id": world.cipher.key_id, "endpoint_limit": 10}
    assert await rows_read(world, sql.LOCK_NEXT_CUSTOMER, customer_limit=20, **search) < 100
    assert await rows_read(world, sql.LOCK_NEXT_ENDPOINT, customer_id=customer_id, **search) < 100
