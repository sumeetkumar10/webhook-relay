"""In-flight limits: what counts, when a place comes free, and whose turn it is."""

import asyncio
from collections import Counter
from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from uuid import UUID

import pytest
from queue_world import (
    LEASE_SECONDS,
    NO_LIMITS,
    ManualClock,
    QueueWorld,
    claim_one,
    queue_world,
    retry_policy,
    sweep,
)
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.database import Database
from webhook_relay.models import Customer, Delivery, Endpoint, ErrorType
from webhook_relay.repositories import queue as sql
from webhook_relay.repositories.queue import InFlightLimits
from webhook_relay.services.queue import ClaimedDelivery, DeliveryQueue
from webhook_relay.services.replay import ReplayService
from webhook_relay.settings import DatabaseSettings

LIMITS = InFlightLimits(endpoint=3, customer=5)


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
async def world(own_database: DatabaseSettings, clock: ManualClock) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, clock) as world:
        yield world


async def claim_all(queue: DeliveryQueue) -> list[ClaimedDelivery]:
    """Claim until the queue says that nothing can be claimed. Only for one worker at a time."""
    found: list[ClaimedDelivery] = []
    while (batch := await queue.claim(100)) is not None:
        assert batch, "a turn was used for nothing"
        found += batch
    return found


def owners(claimed: Sequence[ClaimedDelivery] | None) -> Counter[UUID]:
    return Counter(item.endpoint_id for item in claimed or [])


async def succeed(queue: DeliveryQueue, item: ClaimedDelivery) -> None:
    assert await queue.record(item.claim, status_code=200, error_type=None, duration_ms=1)


async def fail(queue: DeliveryQueue, item: ClaimedDelivery) -> None:
    error = ErrorType.HTTP_STATUS
    assert await queue.record(item.claim, status_code=500, error_type=error, duration_ms=1)


async def in_flight(world: QueueWorld) -> Counter[UUID]:
    query = (
        select(Delivery.endpoint_id, func.count())
        .where(Delivery.status == "in_flight")
        .group_by(Delivery.endpoint_id)
    )
    async with world.sessions() as session:
        return Counter({row[0]: row[1] for row in await session.execute(query)})


async def last_claimed(
    world: QueueWorld, table: type[Customer] | type[Endpoint], row_id: UUID
) -> datetime | None:
    async with world.sessions() as session:
        return await session.scalar(select(table.last_claimed_at).where(table.id == row_id))


# What counts


@pytest.mark.parametrize(
    ("asked", "endpoint", "customer", "expected"),
    [(2, 3, 5, 2), (10, 3, 5, 3), (10, 9, 4, 4), (10, 4, 4, 4)],
)
async def test_smallest_limit_wins(
    world: QueueWorld, asked: int, endpoint: int, customer: int, expected: int
) -> None:
    await world.new_target(20)
    queue = world.queue(limits=InFlightLimits(endpoint, customer))
    assert len(await queue.claim(asked) or []) == expected


async def test_limits_hold_across_workers_and_endpoints(world: QueueWorld) -> None:
    customer_id = await world.customer()
    endpoints = [await world.endpoint(customer_id) for _ in range(3)]
    for endpoint_id in endpoints:
        await world.deliveries(endpoint_id, 10)
    _, other, _ = await world.new_target(10)

    first = owners(await world.queue(limits=LIMITS).claim(100))
    found = first + owners(await claim_all(world.queue(limits=LIMITS)))
    assert found[other] == LIMITS.endpoint
    assert sum(found[item] for item in endpoints) == LIMITS.customer
    assert sorted(found[item] for item in endpoints) == [0, 2, 3]
    assert await in_flight(world) == found


async def test_workers_that_claim_at_once_reach_exactly_the_limits(world: QueueWorld) -> None:
    customers = {}
    for _ in range(3):
        customer_id = await world.customer()
        customers[customer_id] = [await world.endpoint(customer_id) for _ in range(3)]
        for endpoint_id in customers[customer_id]:
            await world.deliveries(endpoint_id, 10)

    async def work() -> None:
        queue = world.queue(limits=LIMITS)
        empty = 0
        while empty < 5:
            empty = 0 if await queue.claim(2) else empty + 1

    await asyncio.gather(*(work() for _ in range(6)))
    found = await in_flight(world)
    for endpoints in customers.values():
        assert max(found[item] for item in endpoints) <= LIMITS.endpoint
        assert sum(found[item] for item in endpoints) == LIMITS.customer


async def test_waiting_and_finished_deliveries_do_not_count(world: QueueWorld) -> None:
    _, _, ids = await world.new_target(9)
    queue = world.queue(limits=LIMITS, policy=retry_policy(max_attempts=1))
    first, second, third = await queue.claim(3) or []
    await succeed(queue, first)
    await fail(queue, second)
    await queue.release(third.claim)
    statuses = Counter([(await world.delivery(item)).status for item in ids])
    assert statuses == {"succeeded": 1, "failed": 1, "pending": 7}
    assert len(await queue.claim(100) or []) == 3


async def test_stale_generation_counts(world: QueueWorld) -> None:
    """The endpoint was disabled and enabled again. Its old requests are still open."""
    _, endpoint_id, _ = await world.new_target(2)
    queue = world.queue(limits=LIMITS)
    old = await queue.claim(2) or []
    async with world.sessions.begin() as session:
        await session.execute(update(Endpoint).values(generation=1))
    await world.deliveries(endpoint_id, 5)
    assert len(await claim_all(queue)) == 1
    await fail(queue, old[0])
    assert len(await claim_all(queue)) == 1


async def test_crashed_attempt_counts_until_it_is_reclaimed(
    world: QueueWorld, clock: ManualClock
) -> None:
    """Also after its lease has ended, because a late result would still be accepted."""
    await world.new_target(10)
    queue = world.queue(limits=LIMITS)
    assert len(await claim_all(queue)) == 3
    clock.advance(LEASE_SECONDS - 1)
    assert await sweep(queue) == []
    assert await queue.claim(100) is None
    clock.advance(2)
    assert await queue.claim(100) is None
    assert len(await sweep(queue)) == 3
    assert len(await claim_all(queue)) == 3


@pytest.mark.parametrize("how", ["success", "retry", "final failure", "release", "reclaim"])
async def test_place_comes_back(world: QueueWorld, clock: ManualClock, how: str) -> None:
    await world.new_target(10)
    attempts = 1 if how == "final failure" else 10
    queue = world.queue(limits=LIMITS, policy=retry_policy(max_attempts=attempts))
    # The others were claimed later, so only the first lease ends below.
    first = await claim_one(queue)
    clock.advance(10)
    assert len(await claim_all(queue)) == 2
    assert await queue.claim(100) is None
    match how:
        case "success":
            await succeed(queue, first)
        case "release":
            assert await queue.release(first.claim)
        case "reclaim":
            clock.advance(LEASE_SECONDS - 10)
            assert len(await sweep(queue)) == 1
        case _:
            await fail(queue, first)
    assert len(await claim_all(queue)) == 1


async def test_lowered_limit_waits_until_there_is_room(world: QueueWorld) -> None:
    """Also if the searches are outdated, so that the free capacity is below zero."""
    await world.new_target(20)
    open_before = await world.queue(limits=InFlightLimits(6, 6)).claim(100) or []
    queue = world.queue(limits=LIMITS)
    assert await queue.claim(100) is None
    with pytest.MonkeyPatch.context() as patch:
        outdated_searches(patch)
        assert await queue.claim(100) == []
    for item in open_before[:3]:
        await succeed(queue, item)
    assert await queue.claim(100) is None
    await succeed(queue, open_before[3])
    assert len(await claim_all(queue)) == 1


# Races


def outdated_searches(patch: pytest.MonkeyPatch) -> None:
    """Both searches find full ones too, as if they had looked just before others claimed."""
    lock_customer, lock_endpoint = sql.lock_next_customer, sql.lock_next_endpoint

    async def customer(
        session: AsyncSession, key_id: str, _: InFlightLimits, now: datetime
    ) -> UUID | None:
        return await lock_customer(session, key_id, NO_LIMITS, now)

    async def endpoint(
        session: AsyncSession, customer_id: UUID, key_id: str, _: InFlightLimits, now: datetime
    ) -> sql.LockedEndpoint | None:
        return await lock_endpoint(session, customer_id, key_id, NO_LIMITS, now)

    patch.setattr(sql, "lock_next_customer", customer)
    patch.setattr(sql, "lock_next_endpoint", endpoint)


@pytest.mark.parametrize(
    ("limits", "expected"), [(InFlightLimits(3, 9), 1), (InFlightLimits(3, 2), 0)]
)
async def test_counts_see_a_claim_that_committed_just_before_the_lock(
    world: QueueWorld, monkeypatch: pytest.MonkeyPatch, limits: InFlightLimits, expected: int
) -> None:
    """Everything that our transaction reads before it has the lock is out of date."""
    await world.new_target(10)
    lock_customer = sql.lock_next_customer
    others: list[ClaimedDelivery] = []

    async def other_worker_is_faster(
        session: AsyncSession, key_id: str, limits: InFlightLimits, now: datetime
    ) -> UUID | None:
        monkeypatch.setattr(sql, "lock_next_customer", lock_customer)
        others.extend(await world.queue(limits=limits).claim(2) or [])
        return await lock_customer(session, key_id, NO_LIMITS, now)

    monkeypatch.setattr(sql, "lock_next_customer", other_worker_is_faster)
    claimed = await world.queue(limits=limits).claim(100) or []
    assert len(others) == 2
    assert len(claimed) == expected


async def test_full_only_under_the_locks_passes_the_turn_on(
    world: QueueWorld, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Otherwise such a customer could stay at the head of the queue."""
    customer_id, endpoint_id, _ = await world.new_target(10)
    queue = world.queue(limits=LIMITS)
    assert len(await queue.claim(100) or []) == 3
    clock.advance(1)
    outdated_searches(monkeypatch)
    assert await queue.claim(100) == []
    assert await last_claimed(world, Customer, customer_id) == clock.now()
    assert await last_claimed(world, Endpoint, endpoint_id) == clock.now()


# Turns


async def test_full_customer_keeps_its_turn(world: QueueWorld, clock: ManualClock) -> None:
    full_id = await world.customer()
    for _ in range(3):
        await world.deliveries(await world.endpoint(full_id), 10)
    queue = world.queue(limits=LIMITS)
    held = await claim_all(queue)
    assert len(held) == LIMITS.customer
    turn = await last_claimed(world, Customer, full_id)

    _, busy, _ = await world.new_target(50)
    for _ in range(6):
        clock.advance(1)
        # Every single claim is for the other customer. None is wasted on the full one.
        claimed = await queue.claim(2) or []
        assert owners(claimed) == {busy: 2}
        for item in claimed:
            await succeed(queue, item)
    assert await last_claimed(world, Customer, full_id) == turn

    # It has waited longest, so it gets the first turn once there is room.
    await succeed(queue, held[0])
    clock.advance(1)
    (item,) = await queue.claim(2) or []
    assert item.endpoint_id != busy


async def test_full_endpoint_keeps_its_turn(world: QueueWorld, clock: ManualClock) -> None:
    customer_id, full, _ = await world.new_target(10)
    queue = world.queue(limits=LIMITS)
    held = await queue.claim(100) or []
    turn = await last_claimed(world, Endpoint, full)
    busy = await world.endpoint(customer_id)
    await world.deliveries(busy, 50)
    for _ in range(6):
        clock.advance(1)
        claimed = await queue.claim(2) or []
        assert owners(claimed) == {busy: 2}
        for item in claimed:
            await succeed(queue, item)
    assert await last_claimed(world, Endpoint, full) == turn
    await succeed(queue, held[0])
    clock.advance(1)
    assert owners(await queue.claim(2)) == {full: 1}


async def test_customer_whose_due_endpoints_are_all_full(
    world: QueueWorld, clock: ManualClock
) -> None:
    """It is below its own limit, but there is nothing to claim for it."""
    customer_id, _, _ = await world.new_target(10)
    await world.endpoint(customer_id)  # has room, but nothing to send
    queue = world.queue(limits=LIMITS)
    assert len(await queue.claim(100) or []) == 3 < LIMITS.customer
    turn = await last_claimed(world, Customer, customer_id)
    clock.advance(1)
    assert await queue.claim(100) is None
    _, other, _ = await world.new_target(2)
    assert owners(await queue.claim(100)) == {other: 2}
    assert await last_claimed(world, Customer, customer_id) == turn


async def test_large_bulk_replay_never_exceeds_the_limits(
    world: QueueWorld, clock: ManualClock
) -> None:
    customer_id, endpoint_id, ids = await world.new_target(40)
    broken = world.queue(policy=retry_policy(max_attempts=1))
    for item in await broken.claim(100) or []:
        await fail(broken, item)
    replays = ReplayService(Database(world.sessions, 5), clock, batch_size=15, call_limit=100)
    assert (await replays.replay_failed(customer_id, endpoint_id, None)).replayed == len(ids)

    queue = world.queue(limits=LIMITS)
    done = 0
    while claimed := await claim_all(queue):
        assert await in_flight(world) == {endpoint_id: len(claimed)}
        assert len(claimed) <= LIMITS.endpoint
        for item in claimed:
            await succeed(queue, item)
        done += len(claimed)
    assert done == len(ids)
