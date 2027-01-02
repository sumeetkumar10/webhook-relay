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
    retry_policy,
    sweep,
)
from sqlalchemy import text, update

from webhook_relay.models import Delivery, ErrorType
from webhook_relay.repositories.queue import SWEEP_BATCH, Claim
from webhook_relay.services.queue import DeliveryQueue, Recorded
from webhook_relay.settings import DatabaseSettings


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
async def world(own_database: DatabaseSettings, clock: ManualClock) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, clock) as world:
        yield world


async def record_success(queue: DeliveryQueue, claim: Claim) -> Recorded | None:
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


async def record_failure(
    queue: DeliveryQueue, claim: Claim, status_code: int = 500, *retry_after: bytes
) -> Recorded | None:
    return await queue.record(
        claim,
        status_code=status_code,
        error_type=ErrorType.HTTP_STATUS,
        duration_ms=7,
        retry_after=retry_after,
    )


async def test_failure_is_retried_with_backoff(world: QueueWorld, clock: ManualClock) -> None:
    """Three attempts: two exact due times, then the end."""
    _, _, (delivery_id,) = await world.new_target()
    numbers = iter([0.5, 0.25])
    queue = world.queue(policy=retry_policy(max_attempts=3, random=lambda: next(numbers)))
    for number, wait in enumerate((11, 42), 1):
        claim = (await claim_one(queue)).claim
        assert (claim.attempt_number, claim.attempt_in_budget) == (number, number)
        clock.advance(2)
        assert await record_failure(queue, claim)
        row = await world.delivery(delivery_id)
        assert (row.status, row.failure_reason, row.completed_at) == ("pending", None, None)
        assert (row.lease_owner, row.lease_expires_at, row.fence) == (None, None, number)
        assert row.next_attempt_at == clock.now() + timedelta(seconds=wait)
        clock.advance(wait - 0.001)
        assert await queue.claim(1) is None
        clock.advance(0.001)
    assert await record_failure(queue, (await claim_one(queue)).claim)
    row = await world.delivery(delivery_id)
    assert (row.status, row.failure_reason) == ("failed", "attempts_exhausted")
    assert (row.next_attempt_at, row.completed_at) == (None, clock.now())
    attempts = await world.attempts(delivery_id)
    assert [(item.attempt_number, item.outcome, item.status_code) for item in attempts] == [
        (number, "failed", 500) for number in (1, 2, 3)
    ]


@pytest.mark.parametrize("last", [False, True])
@pytest.mark.parametrize(
    ("error_type", "status_code", "failure_reason"),
    [
        (ErrorType.HTTP_STATUS, 410, "gone"),
        (ErrorType.SECRET_ERROR, None, "secret_error"),
    ],
)
async def test_failures_that_are_never_retried(
    world: QueueWorld,
    error_type: ErrorType,
    status_code: int | None,
    failure_reason: str,
    last: bool,
) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue(policy=retry_policy(max_attempts=1 if last else 10))
    claim = (await claim_one(queue)).claim
    assert await queue.record(claim, status_code=status_code, error_type=error_type, duration_ms=0)
    row = await world.delivery(delivery_id)
    assert (row.status, row.failure_reason) == ("failed", failure_reason)
    (attempt,) = await world.attempts(delivery_id)
    assert (attempt.outcome, attempt.error_type) == ("failed", error_type)
    assert attempt.status_code == status_code


@pytest.mark.parametrize("status_code", [301, 400, 401, 404, 408, 429, 500, 503])
async def test_other_statuses_are_retried(world: QueueWorld, status_code: int) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue()
    assert await record_failure(queue, (await claim_one(queue)).claim, status_code)
    assert (await world.delivery(delivery_id)).status == "pending"


@pytest.mark.parametrize(
    ("status_code", "retry_after", "wait"),
    [
        (429, [b"60"], 60),
        (503, [b"60"], 60),
        (503, [b"Fri, 02 Jan 2026 03:05:05 GMT"], 60),
        (503, [b"5"], 10),
        (503, [b"-60"], 10),
        (503, [b"60", b"60"], 10),
        (503, [b"9" * 30], 86_400),
        (500, [b"60"], 10),
        (404, [b"60"], 10),
    ],
)
async def test_retry_after(
    world: QueueWorld, clock: ManualClock, status_code: int, retry_after: list[bytes], wait: int
) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue()
    assert await record_failure(queue, (await claim_one(queue)).claim, status_code, *retry_after)
    row = await world.delivery(delivery_id)
    assert row.next_attempt_at == clock.now() + timedelta(seconds=wait)


async def test_recording_a_retry_twice_changes_nothing(
    world: QueueWorld, clock: ManualClock
) -> None:
    """As after a lost answer to the commit."""
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue()
    claim = (await claim_one(queue)).claim
    assert await record_failure(queue, claim)
    before = await world.rows(delivery_id)
    clock.advance(1)
    assert not await record_failure(queue, claim)
    assert not await record_success(queue, claim)
    assert await world.rows(delivery_id) == before


async def test_late_failure_after_a_new_claim_changes_nothing(
    world: QueueWorld, clock: ManualClock
) -> None:
    """The delivery is in flight again. Without the fence, this would end the new claim."""
    _, _, (delivery_id,) = await world.new_target()
    slow, fast = world.queue(), world.queue()
    old = (await claim_one(slow)).claim
    clock.advance(LEASE_SECONDS)
    assert len(await sweep(fast)) == 1
    clock.advance(RETRY_DELAY_SECONDS)
    new = (await claim_one(fast)).claim
    before = await world.rows(delivery_id)
    assert not await record_failure(slow, old)
    assert await world.rows(delivery_id) == before
    assert await record_success(fast, new)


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
    assert len(await sweep(fast)) == 1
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
    await sweep(world.queue())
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
    assert await sweep(queue) == []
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


async def test_crashed_attempt_uses_the_same_backoff(world: QueueWorld, clock: ManualClock) -> None:
    _, _, (delivery_id,) = await world.new_target()
    numbers = iter([0.5, 0.25])
    queue = world.queue(policy=retry_policy(random=lambda: next(numbers)))
    for number, wait in enumerate((11, 42), 1):
        await claim_one(queue)
        clock.advance(LEASE_SECONDS - 0.001)
        assert await sweep(queue) == []
        clock.advance(0.001)
        assert [(item.delivery_id, item.status) for item in await sweep(queue)] == [
            (delivery_id, "pending")
        ]
        row = await world.delivery(delivery_id)
        assert (row.fence, row.attempts_total, row.lease_expires_at) == (2 * number, number, None)
        assert row.next_attempt_at == clock.now() + timedelta(seconds=wait)
        attempt = (await world.attempts(delivery_id))[-1]
        assert (attempt.outcome, attempt.error_type) == ("crashed", "worker_crash")
        assert (attempt.duration_ms, attempt.finished_at) == (None, clock.now())
        assert await queue.claim(1) is None
        clock.advance(wait)


async def test_one_sweep_gives_each_delivery_its_own_time(
    world: QueueWorld, clock: ManualClock
) -> None:
    """In one batch: a first attempt, a second one, and one that was the last."""
    _, endpoint_id, _ = await world.new_target(0)
    numbers = iter([0.5, 0.25])
    queue = world.queue(policy=retry_policy(max_attempts=3, random=lambda: next(numbers)))
    first, second, third = await world.deliveries(endpoint_id, 3)
    async with world.sessions.begin() as session:
        for delivery_id, before in ((second, 1), (third, 2)):
            await session.execute(
                update(Delivery)
                .where(Delivery.id == delivery_id)
                .values(attempts_total=before, attempts_in_budget=before)
            )
    assert len(await queue.claim(3) or []) == 3
    clock.advance(LEASE_SECONDS)
    assert len(await sweep(queue)) == 3
    due = [(await world.delivery(item)).next_attempt_at for item in (first, second, third)]
    assert due[2] is None
    waits = {(time - clock.now()).total_seconds() for time in due[:2] if time is not None}
    # The order within a batch is not fixed, so either one may get the first number.
    assert waits in ({11, 42}, {10.5, 44})
    assert (await world.delivery(third)).failure_reason == "attempts_exhausted"


async def test_a_delivery_that_always_crashes_its_worker_fails(
    world: QueueWorld, clock: ManualClock
) -> None:
    _, _, (delivery_id,) = await world.new_target()
    queue = world.queue(policy=retry_policy(max_attempts=3, factor=1))
    statuses = []
    for _ in range(3):
        await claim_one(queue)
        clock.advance(LEASE_SECONDS)
        statuses += [item.status for item in await sweep(queue)]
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
    found = await asyncio.gather(sweep(queue), sweep(world.queue()))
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
            assert [item.delivery_id for item in await sweep(queue)] == [second]
    assert [item.delivery_id for item in await sweep(queue)] == [first]
