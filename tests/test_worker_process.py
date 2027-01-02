"""Real worker processes: signals, exit codes and what they leave behind."""

import asyncio
import time
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from queue_world import QueueWorld, queue_world
from receivers import Request, answer, running_receiver
from sqlalchemy import text
from worker_world import until, until_status, worker_process, worker_settings

from webhook_relay.clock import SystemClock
from webhook_relay.settings import DatabaseSettings


@pytest.fixture
async def world(own_database: DatabaseSettings) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, SystemClock()) as world:
        yield world


async def respond_slowly(request: Request, writer: asyncio.StreamWriter) -> None:
    await asyncio.sleep(0.7)
    await answer(200)(request, writer)


async def test_sigterm_during_a_request(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    async with running_receiver(respond_slowly) as receiver:
        endpoint_id = await world.endpoint(
            await world.customer(), f"http://127.0.0.1:{receiver.port}/"
        )
        (delivery_id,) = await world.deliveries(endpoint_id)
        settings = worker_settings(own_database, world, receiver.port)
        async with worker_process(settings, tmp_path) as worker:
            await until(lambda: len(receiver.requests) == 1)
            worker.terminate()
            assert (await world.delivery(delivery_id)).status == "in_flight"
            assert await worker.exit_code(settings.shutdown_seconds()) == 0
        assert (await world.delivery(delivery_id)).status == "succeeded"
        assert "Worker stopped" in worker.text


async def test_sigterm_during_a_claim(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """The claim waits for a table lock when the signal arrives. It ends, and is given back."""
    waiting = text(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
        " AND wait_event_type = 'Lock' AND query LIKE '%INSERT INTO attempts%'"
    )
    _, _, (delivery_id,) = await world.new_target()
    settings = worker_settings(
        own_database, world, database_timeout_seconds=5, lease_seconds=20, shutdown_grace_seconds=30
    )
    async with worker_process(settings, tmp_path) as worker:
        async with world.sessions() as observer, world.sessions.begin() as session:
            await session.execute(text("LOCK TABLE attempts IN ACCESS EXCLUSIVE MODE"))
            async with asyncio.timeout(10):
                while not await observer.scalar(waiting):
                    await observer.rollback()
                    await asyncio.sleep(0.02)
            worker.terminate()
            await asyncio.sleep(0.2)
        assert await worker.exit_code(settings.shutdown_seconds()) == 0
    row = await world.delivery(delivery_id)
    assert (row.status, row.fence, row.attempts_total) == ("pending", 2, 0)
    assert await world.attempts(delivery_id) == []


@pytest.mark.parametrize("loop", ["_claim_loop", "_sweep_loop"])
@pytest.mark.parametrize("ending", ["raise RuntimeError('message-marker')", "return"])
async def test_worker_stops_cleanly_when_a_loop_ends(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path, loop: str, ending: str
) -> None:
    """The request that is already on its way is finished and recorded first."""
    patch = f"""
import asyncio
from webhook_relay.services.delivery_worker import DeliveryWorker
real = DeliveryWorker.{loop}
async def broken(self):
    task = asyncio.create_task(real(self))
    while not self._active:
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.2)
    task.cancel()
    {ending}
DeliveryWorker.{loop} = broken
"""
    async with running_receiver(respond_slowly) as receiver:
        endpoint_id = await world.endpoint(
            await world.customer(), f"http://127.0.0.1:{receiver.port}/"
        )
        (delivery_id,) = await world.deliveries(endpoint_id)
        settings = worker_settings(own_database, world, receiver.port)
        async with worker_process(settings, tmp_path, patch) as worker:
            assert await worker.exit_code(15) == 1
    assert (await world.delivery(delivery_id)).status == "succeeded"
    assert "A loop ended unexpectedly" in worker.text
    assert "Worker stopped" in worker.text
    assert ("RuntimeError" in worker.text) == ending.startswith("raise")
    assert "message-marker" not in worker.text


async def test_hanging_lookup_does_not_delay_the_exit(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    patch = """
import socket, time
real = socket.getaddrinfo
def look_up(host, *args, **kwargs):
    if host == "hangs.example":
        time.sleep(60)
    return real(host, *args, **kwargs)
socket.getaddrinfo = look_up
"""
    endpoint_id = await world.endpoint(await world.customer(), "https://hangs.example/")
    (delivery_id,) = await world.deliveries(endpoint_id)
    settings = worker_settings(own_database, world, max_attempts=1)
    async with worker_process(settings, tmp_path, patch) as worker:
        await until_status(world, delivery_id, "failed")
        started = time.perf_counter()
        worker.terminate()
        assert await worker.exit_code(10) == 0
        assert time.perf_counter() - started < 5
    (attempt,) = await world.attempts(delivery_id)
    assert attempt.error_type == "timeout"


async def test_bad_settings_end_with_a_readable_message(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    settings = worker_settings(own_database, world).model_copy(update={"lease_seconds": 1.0})
    async with worker_process(settings, tmp_path) as worker:
        assert await worker.exit_code(10) == 1
    assert "LEASE_SECONDS must be longer than" in worker.text
    assert "Traceback" not in worker.text


@pytest.mark.parametrize(("slots", "warned"), [(20, True), (21, False)])
async def test_warning_when_one_customer_can_fill_the_worker(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path, slots: int, warned: bool
) -> None:
    settings = worker_settings(own_database, world, send_slots=slots)
    async with worker_process(settings, tmp_path) as worker:
        await until(lambda: "Worker started" in worker.text)
        worker.terminate()
        assert await worker.exit_code(settings.shutdown_seconds()) == 0
    assert ("One customer can fill all send slots" in worker.text) == warned
