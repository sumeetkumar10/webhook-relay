"""Slow and dead endpoints beside healthy ones, with real worker processes.

No test compares durations. A healthy delivery must arrive while the slow requests are still open.
"""

import asyncio
import socket
from collections import Counter
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from pathlib import Path
from uuid import UUID

import pytest
from queue_world import QueueWorld, queue_world
from receivers import LocalReceiver, Request, answer, running_receiver
from sqlalchemy import func, select
from worker_world import until, worker_process, worker_settings

from webhook_relay.clock import SystemClock
from webhook_relay.models import Attempt, Delivery
from webhook_relay.settings import DatabaseSettings, WorkerSettings

ENDPOINT_LIMIT, CUSTOMER_LIMIT, SLOTS = 3, 6, 10


@pytest.fixture
async def world(own_database: DatabaseSettings) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, SystemClock()) as world:
        yield world


def patient_settings(
    database: DatabaseSettings, world: QueueWorld, *ports: int, **overrides: object
) -> WorkerSettings:
    """A slow request stays open for longer than any of these tests needs."""
    values: dict[str, object] = {
        "request_timeout_seconds": 40,
        "connect_timeout_seconds": 40,
        "lease_seconds": 60,
        "shutdown_grace_seconds": 60,
        "send_slots": SLOTS,
        "max_in_flight_per_endpoint": ENDPOINT_LIMIT,
        "max_in_flight_per_customer": CUSTOMER_LIMIT,
    }
    return worker_settings(database, world, *ports, **{**values, **overrides})


class OpenRequests:
    """Counts the requests that are open at the same time. The path is /customer/endpoint."""

    def __init__(self, seconds: float) -> None:
        self._seconds = seconds
        self._now: Counter[str] = Counter()
        self.most: Counter[str] = Counter()

    async def respond(self, request: Request, writer: asyncio.StreamWriter) -> None:
        path = request.line.split(" ")[1]
        names = (path, path.rsplit("/", 1)[0])
        for name in names:
            self._now[name] += 1
            self.most[name] = max(self.most[name], self._now[name])
        await asyncio.sleep(self._seconds)
        # Before the answer, because the worker may send the next one as soon as it has this one.
        for name in names:
            self._now[name] -= 1
        await answer(200)(request, writer)


class Gate:
    """Holds back every answer until it is opened."""

    def __init__(self) -> None:
        self.opened = asyncio.Event()

    async def respond(self, request: Request, writer: asyncio.StreamWriter) -> None:
        await self.opened.wait()
        await answer(200)(request, writer)


def url_of(receiver: LocalReceiver, path: str = "/") -> str:
    return f"http://127.0.0.1:{receiver.port}{path}"


async def count(world: QueueWorld, endpoints: list[UUID], status: str) -> int:
    query = (
        select(func.count())
        .select_from(Delivery)
        .where(Delivery.endpoint_id.in_(endpoints), Delivery.status == status)
    )
    async with world.sessions() as session:
        return (await session.scalars(query)).one()


async def until_count(world: QueueWorld, endpoints: list[UUID], status: str, number: int) -> None:
    async with asyncio.timeout(20):
        while await count(world, endpoints, status) != number:  # noqa: ASYNC110
            await asyncio.sleep(0.05)


async def slow_customer(world: QueueWorld, receiver: LocalReceiver, endpoints: int) -> UUID:
    """A customer with a backlog on several endpoints of this receiver."""
    customer_id = await world.customer()
    for _ in range(endpoints):
        await world.deliveries(await world.endpoint(customer_id, url_of(receiver)), 10)
    return customer_id


async def test_receiver_never_sees_more_than_the_limits(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    opened = OpenRequests(0.1)
    endpoints = []
    async with running_receiver(opened.respond) as receiver:
        for customer in "ab":
            customer_id = await world.customer()
            for endpoint in "123":
                url = url_of(receiver, f"/{customer}/{endpoint}")
                endpoints.append(await world.endpoint(customer_id, url))
                await world.deliveries(endpoints[-1], 15)
        settings = patient_settings(
            own_database, world, receiver.port, max_in_flight_per_customer=5
        )
        async with (
            worker_process(settings, tmp_path),
            worker_process(settings, tmp_path),
        ):
            await until_count(world, endpoints, "succeeded", 90)
    by_endpoint = {name: most for name, most in opened.most.items() if name.count("/") == 2}
    assert len(by_endpoint) == 6
    assert max(by_endpoint.values()) == ENDPOINT_LIMIT
    assert {name: opened.most[name] for name in ("/a", "/b")} == {"/a": 5, "/b": 5}


async def test_slow_endpoint_with_a_large_backlog(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    async with (
        running_receiver(Gate().respond) as silent,
        running_receiver(answer(200)) as healthy,
    ):
        customers = [await world.customer() for _ in range(3)]
        slow = await world.endpoint(customers[0], url_of(silent))
        await world.deliveries(slow, 100)
        settings = patient_settings(own_database, world, silent.port, healthy.port)
        async with worker_process(settings, tmp_path):
            await until(lambda: len(silent.requests) == ENDPOINT_LIMIT)
            # One beside it with the same customer, the others with other customers.
            others = [await world.endpoint(item, url_of(healthy)) for item in customers]
            for endpoint_id in others:
                await world.deliveries(endpoint_id, 20)
            await until_count(world, others, "succeeded", 60)
            # All this happened beside the same slow requests.
            assert await count(world, [slow], "in_flight") == ENDPOINT_LIMIT
            assert len(silent.requests) == ENDPOINT_LIMIT


@contextmanager
def dead_port() -> Iterator[int]:
    """A port where connecting hangs: its queue is full, and nobody accepts from it."""
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen(0)
        address = server.getsockname()
        waiting = [socket.socket() for _ in range(4)]
        for client in waiting:
            client.setblocking(False)
            client.connect_ex(address)
        try:
            yield address[1]
        finally:
            for client in waiting:
                client.close()


async def test_dead_endpoint(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """Connecting times out, which takes as long as a receiver that never answers."""
    with dead_port() as port:
        async with running_receiver(answer(200)) as healthy:
            customer_id = await world.customer()
            dead = await world.endpoint(customer_id, f"http://127.0.0.1:{port}/")
            await world.deliveries(dead, 100)
            settings = patient_settings(
                own_database, world, port, healthy.port, connect_timeout_seconds=8, max_attempts=1
            )
            async with worker_process(settings, tmp_path):
                await until_count(world, [dead], "in_flight", ENDPOINT_LIMIT)
                others = [
                    await world.endpoint(customer_id, url_of(healthy)),
                    await world.endpoint(await world.customer(), url_of(healthy)),
                ]
                for endpoint_id in others:
                    await world.deliveries(endpoint_id, 20)
                await until_count(world, others, "succeeded", 40)
                # None of the connections had given up yet.
                assert await count(world, [dead], "failed") == 0
                assert await count(world, [dead], "in_flight") == ENDPOINT_LIMIT
                await until_count(world, [dead], "failed", ENDPOINT_LIMIT)
    async with world.sessions() as session:
        failed = select(Attempt.error_type).where(Attempt.outcome == "failed")
        assert set(await session.scalars(failed)) == {"timeout"}


async def test_customer_with_many_slow_endpoints(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """Together they would fill the worker. The limit of their customer stops them."""
    async with (
        running_receiver(Gate().respond) as silent,
        running_receiver(answer(200)) as healthy,
    ):
        await slow_customer(world, silent, endpoints=8)
        settings = patient_settings(own_database, world, silent.port, healthy.port)
        async with worker_process(settings, tmp_path):
            await until(lambda: len(silent.requests) == CUSTOMER_LIMIT)
            other = await world.endpoint(await world.customer(), url_of(healthy))
            await world.deliveries(other, 30)
            await until_count(world, [other], "succeeded", 30)
            assert len(silent.requests) == CUSTOMER_LIMIT


async def test_three_slow_customers_fill_a_worker_but_two_do_not(
    world: QueueWorld, own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """The documented end of the protection, with the default limits and send slots."""
    gate = Gate()
    async with (
        running_receiver(gate.respond) as silent,
        running_receiver(answer(200)) as healthy,
    ):
        for _ in range(2):
            await slow_customer(world, silent, endpoints=4)
        settings = patient_settings(
            own_database,
            world,
            silent.port,
            healthy.port,
            send_slots=50,
            max_in_flight_per_endpoint=5,
            max_in_flight_per_customer=20,
        )
        async with worker_process(settings, tmp_path):
            await until(lambda: len(silent.requests) == 40)
            other = await world.endpoint(await world.customer(), url_of(healthy))
            await world.deliveries(other, 10)
            await until_count(world, [other], "succeeded", 10)
            assert len(silent.requests) == 40

            await slow_customer(world, silent, endpoints=4)
            await until(lambda: len(silent.requests) == 50)
            await world.deliveries(other, 10)
            await asyncio.sleep(0.5)  # many polls
            assert await count(world, [other], "pending") == 10
            gate.opened.set()
            await until_count(world, [other], "succeeded", 20)
