import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
from queue_world import (
    LEASE_SECONDS,
    RETRY_DELAY_SECONDS,
    ManualClock,
    QueueWorld,
    claim_one,
    queue_world,
)
from sqlalchemy import text

from webhook_relay.models import ErrorType
from webhook_relay.repositories.queue import SWEEP_BATCH, Claim
from webhook_relay.services.queue import DeliveryQueue
from webhook_relay.settings import DatabaseSettings


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
async def world(own_database: DatabaseSettings, clock: ManualClock) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, clock) as world:
        yield world


async def record_success(queue: DeliveryQueue, claim: Claim) -> bool:
    return await queue.record(claim, status_code=200, error_type=None, duration_ms=5)


async def test_success(world: QueueWorld, clock: ManualClock) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue()
    claimed = await claim_one(queue)
    clock.advance(2)
    assert await record_success(queue, claimed.claim)
    row = await world.delivery(delivery_id)
    assert (row.status, row.failure_reason, row.next_attempt_at) == ("succeeded", None, None)
    assert (row.lease_owner, row.lease_expires_at) == (None, None)
    assert row.completed_at == row.updated_at == clock.now()
    (attempt,) = await world.attempts(delivery_id)
    assert (attempt.outcome, attempt.status_code, attempt.duration_ms) == ("succeeded", 200, 5)
    assert (attempt.error_type, attempt.finished_at) == (None, clock.now())


@pytest.mark.parametrize(
    ("error_type", "status_code", "failure_reason"),
    [
        (ErrorType.HTTP_STATUS, 500, "attempts_exhausted"),
        (ErrorType.TIMEOUT, None, "attempts_exhausted"),
        (ErrorType.SECRET_ERROR, None, "secret_error"),
    ],
)
async def test_failure_is_final(
    world: QueueWorld, error_type: ErrorType, status_code: int | None, failure_reason: str
) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue()
    claim = (await claim_one(queue)).claim
    assert await queue.record(claim, status_code=status_code, error_type=error_type, duration_ms=0)
    row = await world.delivery(delivery_id)
    assert (row.status, row.failure_reason) == ("failed", failure_reason)
    (attempt,) = await world.attempts(delivery_id)
    assert (attempt.outcome, attempt.error_type) == ("failed", error_type)
    assert attempt.status_code == status_code


async def test_recording_twice_changes_nothing(world: QueueWorld, clock: ManualClock) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue()
    claim = (await claim_one(queue)).claim
    assert await record_success(queue, claim)
    before = await world.rows(delivery_id)
    clock.advance(1)
    assert not await queue.record(
        claim, status_code=500, error_type=ErrorType.HTTP_STATUS, duration_ms=1
    )
    assert not await queue.release(claim)
    assert await world.rows(delivery_id) == before


async def test_late_result_after_a_new_claim_changes_nothing(
    world: QueueWorld, clock: ManualClock
) -> None:
    """The delivery is in flight again, so only the fence tells the old claim from the new one."""
    _, _, (delivery_id,) = await world.new_target()
    slow, fast = world.queue(), world.queue()
    old = (await claim_one(slow)).claim
    clock.advance(LEASE_SECONDS)
    assert len(await fast.sweep()) == 1
    clock.advance(RETRY_DELAY_SECONDS)
    new = (await claim_one(fast)).claim
    assert (new.fence, new.attempt_number) == (old.fence + 2, 2)
    before = await world.rows(delivery_id)
    assert not await record_success(slow, old)
    assert not await slow.release(old)
    assert await world.rows(delivery_id) == before
    assert await record_success(fast, new)
    assert [attempt.outcome for attempt in await world.attempts(delivery_id)] == [
        "crashed",
        "succeeded",
    ]


async def test_late_result_after_a_reclaim_changes_nothing(
    world: QueueWorld, clock: ManualClock
) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue()
    claim = (await claim_one(queue)).claim
    clock.advance(LEASE_SECONDS)
    await world.queue().sweep()
    before = await world.rows(delivery_id)
    assert not await record_success(queue, claim)
    assert await world.rows(delivery_id) == before


async def test_result_after_expiry_but_before_the_reclaim_counts(
    world: QueueWorld, clock: ManualClock
) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue()
    claim = (await claim_one(queue)).claim
    clock.advance(LEASE_SECONDS * 2)
    assert await record_success(queue, claim)
    assert await queue.sweep() == []
    assert (await world.delivery(delivery_id)).status == "succeeded"


async def test_release_counts_nothing(world: QueueWorld, clock: ManualClock) -> None:
    _, _, (delivery_id,) = await world.new_target()
    due = (await world.delivery(delivery_id)).next_attempt_at
    queue = world.queue()
    claim = (await claim_one(queue)).claim
    clock.advance(1)
    assert await queue.release(claim)
    row = await world.delivery(delivery_id)
    assert (row.status, row.next_attempt_at, row.lease_owner) == ("pending", due, None)
    assert (row.fence, row.attempts_total, row.attempts_in_budget) == (2, 0, 0)
    assert await world.attempts(delivery_id) == []
    # The old claim is worthless, and the number of the attempt is free again.
    assert not await record_success(queue, claim)
    again = (await claim_one(queue)).claim
    assert (again.fence, again.attempt_number) == (3, 1)


async def test_sweep_retries_after_a_fixed_delay(world: QueueWorld, clock: ManualClock) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue()
    await claim_one(queue)
    clock.advance(LEASE_SECONDS - 0.001)
    assert await queue.sweep() == []
    clock.advance(0.001)
    assert [(item.delivery_id, item.status) for item in await queue.sweep()] == [
        (delivery_id, "pending")
    ]
    row = await world.delivery(delivery_id)
    assert (row.fence, row.attempts_total, row.lease_expires_at) == (2, 1, None)
    assert row.next_attempt_at == clock.now() + timedelta(seconds=RETRY_DELAY_SECONDS)
    (attempt,) = await world.attempts(delivery_id)
    assert (attempt.outcome, attempt.error_type) == ("crashed", "worker_crash")
    assert (attempt.duration_ms, attempt.finished_at) == (None, clock.now())
    assert await queue.claim(1) is None


async def test_a_delivery_that_always_crashes_its_worker_fails(
    world: QueueWorld, clock: ManualClock
) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue(max_attempts=3)
    statuses = []
    for _ in range(3):
        await claim_one(queue)
        clock.advance(LEASE_SECONDS)
        statuses += [item.status for item in await queue.sweep()]
        clock.advance(RETRY_DELAY_SECONDS)
    assert statuses == ["pending", "pending", "failed"]
    row = await world.delivery(delivery_id)
    assert (row.failure_reason, row.attempts_total) == ("attempts_exhausted", 3)
    assert row.next_attempt_at is None
    assert row.completed_at is not None
    assert [attempt.outcome for attempt in await world.attempts(delivery_id)] == ["crashed"] * 3
    assert await queue.claim(1) is None


async def test_two_sweepers_share_the_work(world: QueueWorld, clock: ManualClock) -> None:
    count = 2 * SWEEP_BATCH + 7
    _, _, expected = await world.new_target(count)
    queue = world.queue()
    assert len(await queue.claim(count) or []) == count
    clock.advance(LEASE_SECONDS)
    found = await asyncio.gather(queue.sweep(), world.queue().sweep())
    swept = [item.delivery_id for batch in found for item in batch]
    assert sorted(swept) == sorted(expected)


async def test_sweep_skips_locked_deliveries(world: QueueWorld, clock: ManualClock) -> None:
    _, _, (first, second) = await world.new_target(2)
    queue = world.queue()
    await queue.claim(2)
    clock.advance(LEASE_SECONDS)
    async with world.sessions.begin() as session:
        await session.execute(
            text("SELECT 1 FROM deliveries WHERE id = :id FOR UPDATE"), {"id": first}
        )
        async with asyncio.timeout(1):
            assert [item.delivery_id for item in await queue.sweep()] == [second]
    assert [item.delivery_id for item in await queue.sweep()] == [first]
