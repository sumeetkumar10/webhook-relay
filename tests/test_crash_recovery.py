"""Real workers that are killed with SIGKILL at a known point, and what another worker makes of it.

Each test says whether the receiver can see the same event twice. See PLAN.md section 8.
"""

import asyncio
import random
from collections import Counter
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from pathlib import Path
from uuid import UUID

import pytest
from queue_world import QueueWorld, queue_world
from receivers import LocalReceiver, Request, answer, running_receiver
from sqlalchemy import func, select, text, update
from worker_world import WorkerProcess, until, until_status, worker_process, worker_settings

from webhook_relay.clock import SystemClock
from webhook_relay.database import Database
from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.models import Attempt, Delivery, Endpoint
from webhook_relay.repositories.queue import STOP_BATCH
from webhook_relay.services.events import EventService
from webhook_relay.settings import DatabaseSettings, WorkerSettings

REACHED = "the process has reached the point"
# Runs in the worker before it starts. It holds the worker at one point until it is killed.
HOLD = f"""
import asyncio, sys
async def hold():
    print({REACHED!r}, file=sys.stderr, flush=True)
    await asyncio.sleep(60)
"""
HOLD_BEFORE_SENDING = f"""{HOLD}
from webhook_relay.clients.webhook import WebhookClient
async def post(self, *args):
    await hold()
WebhookClient.post = post
"""
HOLD_BEFORE_RECORDING = f"""{HOLD}
from webhook_relay.services.queue import DeliveryQueue
async def record(self, *args, **kwargs):
    await hold()
DeliveryQueue.record = record
"""
HOLD_AFTER_RECORDING = f"""{HOLD}
from webhook_relay.services.queue import DeliveryQueue
real = DeliveryQueue.record
async def record(self, *args, **kwargs):
    assert await real(self, *args, **kwargs)
    await hold()
DeliveryQueue.record = record
"""
HOLD_INSIDE_A_STOP_BATCH = f"""{HOLD}
from webhook_relay.repositories import queue
real = queue.stop_stale
async def stop_stale(*args):
    assert await real(*args)
    await hold()
queue.stop_stale = stop_stale
"""


@pytest.fixture
async def world(own_database: DatabaseSettings) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, SystemClock()) as world:
        yield world


async def new_delivery(world: QueueWorld, receiver: LocalReceiver) -> UUID:
    endpoint_id = await world.endpoint(await world.customer(), f"http://127.0.0.1:{receiver.port}/")
    (delivery_id,) = await world.deliveries(endpoint_id)
    return delivery_id


async def until_reached(worker: WorkerProcess) -> None:
    await until(lambda: REACHED in worker.text, 20)


async def until_a_lock_is_awaited(world: QueueWorld) -> None:
    waiting = text(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
        " AND wait_event_type = 'Lock'"
    )
    async with asyncio.timeout(20), world.sessions() as observer:
        while not await observer.scalar(waiting):
            await observer.rollback()
            await asyncio.sleep(0.02)


async def outcomes(world: QueueWorld, delivery_id: UUID) -> list[str]:
    return [attempt.outcome for attempt in await world.attempts(delivery_id)]


async def let_another_worker_finish(
    world: QueueWorld, settings: WorkerSettings, folder: Path, delivery_id: UUID
) -> None:
    async with worker_process(settings, folder):
        await until_status(world, delivery_id, "succeeded", 20)


async def test_killed_before_the_claim_commits(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """No duplicate is possible: nobody knows of this claim, and nothing was sent."""
    async with running_receiver(answer(200)) as receiver:
        delivery_id = await new_delivery(world, receiver)
        before = await world.rows(delivery_id)
        settings = worker_settings(own_database, world, receiver.port)
        patient = worker_settings(
            own_database, world, receiver.port, database_timeout_seconds=10, lease_seconds=20
        )
        async with worker_process(patient, tmp_path) as worker, world.sessions.begin() as session:
            await session.execute(text("LOCK TABLE attempts IN ACCESS EXCLUSIVE MODE"))
            await until_a_lock_is_awaited(world)
            await worker.kill()
        assert await world.rows(delivery_id) == before
        await let_another_worker_finish(world, settings, tmp_path, delivery_id)
    assert await outcomes(world, delivery_id) == ["succeeded"]
    assert len(receiver.requests) == 1


async def test_killed_after_the_claim_and_before_sending(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """No duplicate is possible, but the attempt counts, because nobody can tell afterwards."""
    async with running_receiver(answer(200)) as receiver:
        delivery_id = await new_delivery(world, receiver)
        settings = worker_settings(own_database, world, receiver.port)
        async with worker_process(settings, tmp_path, HOLD_BEFORE_SENDING) as worker:
            await until_reached(worker)
            await worker.kill()
        assert receiver.connections == 0
        assert (await world.delivery(delivery_id)).status == "in_flight"
        await let_another_worker_finish(world, settings, tmp_path, delivery_id)
    assert await outcomes(world, delivery_id) == ["crashed", "succeeded"]
    assert len(receiver.requests) == 1


async def test_killed_while_sending(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """A duplicate is possible, and happens here: the receiver has the request, but no answer
    reached anybody."""

    async def never_answer_the_first(request: Request, writer: asyncio.StreamWriter) -> None:
        if len(receiver.requests) == 1:
            await asyncio.sleep(60)
        await answer(200)(request, writer)

    async with running_receiver(never_answer_the_first) as receiver:
        delivery_id = await new_delivery(world, receiver)
        settings = worker_settings(own_database, world, receiver.port)
        async with worker_process(settings, tmp_path) as worker:
            await until(lambda: len(receiver.requests) == 1, 20)
            await worker.kill()
        assert (await world.delivery(delivery_id)).status == "in_flight"
        await let_another_worker_finish(world, settings, tmp_path, delivery_id)
    assert await outcomes(world, delivery_id) == ["crashed", "succeeded"]
    await assert_sent_twice(world, receiver, delivery_id)


async def test_killed_after_the_answer_and_before_the_result_is_stored(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """A duplicate is certain here: the receiver answered 200, but the answer died with the
    worker."""
    async with running_receiver(answer(200)) as receiver:
        delivery_id = await new_delivery(world, receiver)
        settings = worker_settings(own_database, world, receiver.port)
        async with worker_process(settings, tmp_path, HOLD_BEFORE_RECORDING) as worker:
            await until_reached(worker)
            await worker.kill()
        assert len(receiver.requests) == 1
        await let_another_worker_finish(world, settings, tmp_path, delivery_id)
    assert await outcomes(world, delivery_id) == ["crashed", "succeeded"]
    await assert_sent_twice(world, receiver, delivery_id)


async def test_killed_while_a_retry_is_being_stored(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """The same, inside the transaction. The attempt counts as crashed and not as failed."""
    async with running_receiver(answer(500)) as receiver:
        delivery_id = await new_delivery(world, receiver)
        settings = worker_settings(own_database, world, receiver.port)
        patient = worker_settings(
            own_database, world, receiver.port, database_timeout_seconds=10, lease_seconds=20
        )
        lock = text("SELECT 1 FROM attempts WHERE delivery_id = :id FOR UPDATE")

        async def answer_once_the_row_is_locked(
            request: Request, writer: asyncio.StreamWriter
        ) -> None:
            await locked.wait()
            await answer(500)(request, writer)

        locked = asyncio.Event()
        receiver.respond = answer_once_the_row_is_locked
        async with worker_process(patient, tmp_path) as worker:
            await until(lambda: len(receiver.requests) == 1, 20)
            async with world.sessions.begin() as session:
                await session.execute(lock, {"id": delivery_id})
                locked.set()
                # The delivery is updated, and the attempt waits for the lock.
                await until_a_lock_is_awaited(world)
                await worker.kill()
        row = await world.delivery(delivery_id)
        assert (row.status, row.fence) == ("in_flight", 1)
        async with world.sessions.begin() as session:  # instead of waiting for 20 seconds
            await session.execute(update(Delivery).values(lease_expires_at=func.now()))
        receiver.respond = answer(200)
        await let_another_worker_finish(world, settings, tmp_path, delivery_id)
    assert await outcomes(world, delivery_id) == ["crashed", "succeeded"]
    await assert_sent_twice(world, receiver, delivery_id)


async def test_killed_after_the_result_is_stored(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """No duplicate is possible."""
    async with running_receiver(answer(200)) as receiver:
        delivery_id = await new_delivery(world, receiver)
        settings = worker_settings(own_database, world, receiver.port)
        async with worker_process(settings, tmp_path, HOLD_AFTER_RECORDING) as worker:
            await until_reached(worker)
            await worker.kill()
        before = await world.rows(delivery_id)
        async with worker_process(settings, tmp_path) as worker:
            # Proof that this one works, and that the lease of the first one is long over.
            other = await new_delivery(world, receiver)
            await until_status(world, other, "succeeded", 20)
            await asyncio.sleep(settings.lease_seconds)
        assert await world.rows(delivery_id) == before
    assert await outcomes(world, delivery_id) == ["succeeded"]
    assert len(receiver.requests) == 2  # one for each of the two deliveries


async def test_killed_inside_a_stop_batch(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """Nothing is sent at all. The batch rolls back, and another worker repeats it."""
    async with running_receiver(answer(200)) as receiver:
        endpoint_id = await world.endpoint(
            await world.customer(), f"http://127.0.0.1:{receiver.port}/"
        )
        count = STOP_BATCH + 10
        await world.deliveries(endpoint_id, count)
        async with world.sessions.begin() as session:
            await session.execute(update(Endpoint).values(status="disabled", generation=1))
        settings = worker_settings(own_database, world, receiver.port)
        patient = worker_settings(
            own_database, world, receiver.port, database_timeout_seconds=10, lease_seconds=20
        )
        failed = select(func.count()).where(Delivery.failure_reason == "endpoint_disabled")

        async def count_stopped() -> int:
            async with world.sessions() as session:
                return (await session.scalars(failed)).one()

        async with worker_process(patient, tmp_path, HOLD_INSIDE_A_STOP_BATCH) as worker:
            await until_reached(worker)
            await worker.kill()
        assert await count_stopped() == 0
        async with worker_process(settings, tmp_path), asyncio.timeout(20):
            while await count_stopped() < count:  # noqa: ASYNC110
                await asyncio.sleep(0.05)
    assert receiver.connections == 0


async def assert_sent_twice(world: QueueWorld, receiver: LocalReceiver, delivery_id: UUID) -> None:
    """With the same id, so that the receiver can recognise the second one."""
    event_id = format_id(IdPrefix.EVENT, (await world.delivery(delivery_id)).event_id)
    assert [request.headers["webhook-id"] for request in receiver.requests] == [event_id] * 2


EVENTS = 60
KILLS = 8


async def test_no_accepted_event_is_lost_when_workers_die_at_random(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """Two workers run while events are accepted. One after the other is killed and replaced."""
    chance = random.Random(20261231)
    delays = random.Random(4)

    async def respond(request: Request, writer: asyncio.StreamWriter) -> None:
        await asyncio.sleep(delays.uniform(0, 0.3))
        await answer(200)(request, writer)

    accepted: list[UUID] = []

    async def accept_events(customers: list[UUID]) -> None:
        events = EventService(Database(world.sessions, 5), SystemClock())
        for number in range(EVENTS):
            event = await events.accept(customers[number % len(customers)], str(number), b"{}")
            accepted.append(event.id)
            await asyncio.sleep(0.06)

    async with running_receiver(respond) as receiver:
        customers = [await world.customer() for _ in range(2)]
        for customer_id in customers:
            await world.endpoint(customer_id, f"http://127.0.0.1:{receiver.port}/")
        settings = worker_settings(
            own_database, world, receiver.port, max_attempts=100, claim_batch_size=5
        )
        async with AsyncExitStack() as stack:

            async def start() -> WorkerProcess:
                return await stack.enter_async_context(worker_process(settings, tmp_path))

            workers = [await start(), await start()]
            accepting = asyncio.create_task(accept_events(customers))
            for _ in range(KILLS):
                # Wait until something is being sent, so that a kill usually hits a request.
                before = len(receiver.requests)
                if not accepting.done():
                    await until(lambda before=before: len(receiver.requests) > before, 20)  # type: ignore[misc]
                await asyncio.sleep(chance.uniform(0, 0.3))
                await workers.pop(0).kill()
                workers.append(await start())
            await accepting
            unfinished = select(func.count()).where(Delivery.completed_at.is_(None))
            async with asyncio.timeout(40):
                while True:
                    async with world.sessions() as session:
                        if not (await session.scalars(unfinished)).one():
                            break
                    await asyncio.sleep(0.05)

    async with world.sessions() as session:
        deliveries = (await session.scalars(select(Delivery))).all()
        attempts = (await session.scalars(select(Attempt))).all()
    assert len(accepted) == len(set(accepted)) == EVENTS
    assert {delivery.event_id for delivery in deliveries} == set(accepted)
    assert {delivery.status for delivery in deliveries} == {"succeeded"}

    received = Counter(
        parse_id(IdPrefix.EVENT, request.headers["webhook-id"]) for request in receiver.requests
    )
    assert set(received) == set(accepted)
    crashes = Counter(item.delivery_id for item in attempts if item.outcome == "crashed")
    assert sum(crashes.values()) >= 3, "the kills hit too little to prove anything"
    for delivery in deliveries:
        # A crashed attempt may or may not have reached the receiver. No other is a duplicate.
        assert 1 <= received[delivery.event_id] <= 1 + crashes[delivery.id]
        assert delivery.attempts_total == 1 + crashes[delivery.id]
