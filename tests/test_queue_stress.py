"""Several workers do random things to the same deliveries. Afterwards, the tables must add up."""

import asyncio
import random
from collections import Counter
from uuid import UUID

from queue_world import QueueWorld, queue_world, retry_policy
from sqlalchemy import select, text

from webhook_relay.clock import SystemClock
from webhook_relay.models import Attempt, Delivery, ErrorType
from webhook_relay.repositories.queue import Claim
from webhook_relay.services.queue import DeliveryQueue
from webhook_relay.settings import DatabaseSettings

SEED = 20261230
WORKERS = 5
LEASE_SECONDS = 0.15
MAX_ATTEMPTS = 4


class Tally:
    """What the workers were told, to compare with what is stored."""

    def __init__(self) -> None:
        self.actions: Counter[str] = Counter()
        self.successes: Counter[UUID] = Counter()
        self.releases: Counter[UUID] = Counter()
        self.late_results_dropped = 0


async def handle(queue: DeliveryQueue, claim: Claim, action: str, tally: Tally) -> None:
    tally.actions[action] += 1
    match action:
        case "crash":
            return
        case "release":
            if await queue.release(claim):
                tally.releases[claim.delivery_id] += 1
            return
        case "late":
            # Past the lease, so that sweepers, new claims and this result all race.
            await asyncio.sleep(LEASE_SECONDS * 1.3)
    error_type = ErrorType.TIMEOUT if action == "failure" else None
    if await queue.record(claim, status_code=None, error_type=error_type, duration_ms=1):
        tally.successes[claim.delivery_id] += error_type is None
    else:
        tally.late_results_dropped += 1


async def work(world: QueueWorld, chance: random.Random, tally: Tally) -> None:
    queue = world.queue(
        policy=retry_policy(max_attempts=MAX_ATTEMPTS, base_seconds=0.01, factor=1),
        lease_seconds=LEASE_SECONDS,
    )
    async with asyncio.TaskGroup() as tasks:
        while True:
            if chance.random() < 0.3:
                await queue.sweep()
            for item in await queue.claim(chance.randint(1, 6)) or []:
                (action,) = chance.choices(
                    ["success", "failure", "crash", "release", "late"], [40, 5, 20, 15, 20]
                )
                tasks.create_task(handle(queue, item.claim, action, tally))
            await asyncio.sleep(chance.uniform(0, 0.01))
            async with world.sessions() as session:
                unfinished = select(Delivery.id).where(Delivery.completed_at.is_(None)).limit(1)
                if await session.scalar(unfinished) is None:
                    return


async def test_random_work_keeps_the_tables_consistent(own_database: DatabaseSettings) -> None:
    chance = random.Random(SEED)
    tally = Tally()
    async with queue_world(own_database, SystemClock()) as world:
        for _ in range(4):
            customer_id = await world.customer()
            for _ in range(2):
                await world.deliveries(await world.endpoint(customer_id), 40)
        # A deadlock would end one of these with an error, which fails the test.
        async with asyncio.timeout(30), asyncio.TaskGroup() as workers:
            for _ in range(WORKERS):
                workers.create_task(work(world, random.Random(chance.random()), tally))
        async with world.sessions() as session:
            deliveries = (await session.scalars(select(Delivery))).all()
            attempts = (
                await session.scalars(select(Attempt).order_by(Attempt.attempt_number))
            ).all()
            deadlocks = await session.scalar(
                text("SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()")
            )
    assert deadlocks == 0
    # Every kind of event really happened, or the test would prove little.
    assert all(tally.actions[action] >= 10 for action in ("success", "crash", "release", "late"))
    assert tally.late_results_dropped > 0
    assert len(deliveries) == 320
    assert {delivery.status for delivery in deliveries} == {"succeeded", "failed"}
    assert max(tally.successes.values()) == 1
    for delivery in deliveries:
        own = [attempt for attempt in attempts if attempt.delivery_id == delivery.id]
        outcomes = Counter(attempt.outcome for attempt in own)
        assert [attempt.attempt_number for attempt in own] == list(range(1, len(own) + 1))
        assert delivery.attempts_total == delivery.attempts_in_budget == len(own) <= MAX_ATTEMPTS
        assert outcomes["in_progress"] == 0
        assert outcomes["succeeded"] == (delivery.status == "succeeded")
        assert outcomes["succeeded"] == tally.successes[delivery.id]
        # Every claim, reclaim and release raised the fence by one, and nothing else did.
        handovers = len(own) + outcomes["crashed"] + 2 * tally.releases[delivery.id]
        assert delivery.fence == handovers
