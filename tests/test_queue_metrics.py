"""The queue exporter: right numbers, a cap, cheap queries, and an answer without Postgres."""

import asyncio
import time
from collections.abc import AsyncIterator

import pytest
from metrics_world import samples
from postgres_faults import FreezableProxy, unreachable_database
from prometheus_client import CollectorRegistry, generate_latest
from queue_world import ManualClock, QueueWorld, queue_world
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import async_sessionmaker
from test_claim import rows_read
from worker_world import until

from webhook_relay.database import Database, create_engine
from webhook_relay.metrics import ApiMetrics, WorkerMetrics
from webhook_relay.models import Endpoint
from webhook_relay.repositories import queue_metrics as sql
from webhook_relay.services.queue_metrics import QueueMetrics, QueueMetricsService
from webhook_relay.settings import DatabaseSettings

VALUES = {
    "queue_deliveries{state=due}",
    "queue_deliveries{state=scheduled}",
    "queue_deliveries{state=in_flight}",
    "oldest_due_age_seconds",
}


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
async def world(own_database: DatabaseSettings, clock: ManualClock) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, clock) as world:
        yield world


class Exporter:
    def __init__(self, world: QueueWorld, *, timeout: float = 5) -> None:
        self.registry = CollectorRegistry()
        self.service = QueueMetricsService(
            Database(world.sessions, timeout),
            world.clock,
            QueueMetrics(self.registry),
            interval_seconds=0.05,
            statement_timeout_seconds=timeout,
        )

    def shown(self) -> dict[str, float]:
        started = time.monotonic()
        generate_latest(self.registry)
        assert time.monotonic() - started < 1
        found = samples(self.registry)
        return {name: value for name, value in found.items() if name in VALUES}


async def test_numbers(world: QueueWorld, clock: ManualClock) -> None:
    exporter = Exporter(world)
    await exporter.service.refresh()
    assert exporter.shown() == dict.fromkeys(VALUES, 0)

    _, endpoint_id, _ = await world.new_target(4)
    assert len(await world.queue().claim(1) or []) == 1
    await world.deliveries(endpoint_id, 2, due_in=60)
    # None of these can be sent, so they are not part of the queue.
    _, disabled, _ = await world.new_target(5)
    _, older, _ = await world.new_target(7)
    async with world.sessions.begin() as session:
        await session.execute(
            update(Endpoint).where(Endpoint.id == disabled).values(status="disabled")
        )
        await session.execute(update(Endpoint).where(Endpoint.id == older).values(generation=1))
    clock.advance(30)
    await exporter.service.refresh()
    found = exporter.shown()
    assert found.pop("oldest_due_age_seconds") == pytest.approx(30, abs=1e-4)
    assert found == {
        "queue_deliveries{state=due}": 3,
        "queue_deliveries{state=scheduled}": 2,
        "queue_deliveries{state=in_flight}": 1,
    }
    shown = samples(exporter.registry)
    assert shown["queue_last_refresh_timestamp_seconds"] == clock.now().timestamp()


async def test_cap(world: QueueWorld) -> None:
    customer_id = await world.customer()
    for due_in in (0, 60):
        # Over two endpoints, so that neither alone reaches it.
        for count in (4, 3):
            await world.deliveries(await world.endpoint(customer_id), count, due_in=due_in)
    for cap, expected in ((8, 7), (7, 7), (6, 6)):
        async with world.sessions() as session:
            state = await sql.read_state(session, world.clock.now(), cap)
        assert (state.due, state.scheduled) == (expected, expected)
    assert sql.COUNT_CAP == 10_000


async def test_reads_the_index_and_not_the_backlog(world: QueueWorld) -> None:
    """Beside many finished and many waiting deliveries, with every plan allowed."""
    _, endpoint_id, _ = await world.new_target()
    await world.new_target(3)
    async with world.sessions.begin() as session:
        await session.execute(
            text(
                "INSERT INTO events (id, customer_id, idempotency_key, payload, payload_sha256,"
                " created_at) SELECT gen_random_uuid(), customer_id, 'k' || i, '{}',"
                " decode(repeat('00', 32), 'hex'), now()"
                " FROM endpoints, generate_series(1, 30000) i WHERE id = :endpoint_id"
            ),
            {"endpoint_id": endpoint_id},
        )
        for status, due, done, rest in (
            ("pending", "'2026-01-01Z'::timestamptz", "NULL::timestamptz", 0),
            ("pending", "'2027-01-01Z'::timestamptz", "NULL::timestamptz", 1),
            ("succeeded", "NULL::timestamptz", "now()", 2),
        ):
            await session.execute(
                text(
                    "INSERT INTO deliveries (id, customer_id, event_id, endpoint_id, status,"
                    " next_attempt_at, completed_at, created_at) SELECT gen_random_uuid(),"
                    f" customer_id, id, :endpoint_id, '{status}', {due}, {done}, now() FROM events"
                    " WHERE idempotency_key LIKE 'k%'"
                    f" AND substr(idempotency_key, 2)::int % 3 = {rest}"
                ),
                {"endpoint_id": endpoint_id},
            )
        await session.execute(text("ANALYZE"))
    now = world.clock.now()
    # 10,000 wait in each state, and 10,000 are finished.
    assert await rows_read(world, sql.COUNT_DUE, now=now, cap=500) <= 510
    assert await rows_read(world, sql.COUNT_SCHEDULED, now=now, cap=500) <= 510
    assert await rows_read(world, sql.OLDEST_DUE, now=now) <= 5
    assert await rows_read(world, sql.COUNT_IN_FLIGHT) == 0


async def until_shown(exporter: Exporter, *, values: bool, seconds: float = 10) -> None:
    await until(lambda: set(exporter.shown()) == (VALUES if values else set()), seconds)


async def test_postgres_that_never_answers(own_database: DatabaseSettings) -> None:
    """Scrapes go on, the values disappear and come back, and the last success stays visible."""
    async with FreezableProxy(own_database).run() as proxy:
        through_proxy = own_database.model_copy(
            update={"database_host": "127.0.0.1", "database_port": proxy.port}
        )
        engine = create_engine(through_proxy, max_connections=1)
        world = QueueWorld(async_sessionmaker(engine, expire_on_commit=False), ManualClock())
        exporter = Exporter(world, timeout=0.5)
        running = asyncio.create_task(exporter.service.run())
        try:
            await until_shown(exporter, values=True)
            assert samples(exporter.registry)["queue_refresh_failures_total"] == 0
            proxy.freeze()
            await until_shown(exporter, values=False)
            found = samples(exporter.registry)
            assert found["queue_refresh_failures_total"] >= 1
            assert found["queue_last_refresh_timestamp_seconds"] == world.clock.now().timestamp()
            proxy.thaw()
            await until_shown(exporter, values=True)
        finally:
            exporter.service.stop()
            await running
            await engine.dispose()


async def test_postgres_that_refuses_connections() -> None:
    async with queue_world(unreachable_database(), ManualClock()) as world:
        exporter = Exporter(world)
        await exporter.service.refresh()
        assert exporter.shown() == {}
        found = samples(exporter.registry)
    assert found == {"queue_refresh_failures_total": 1}


async def test_postgres_ends_a_slow_query(world: QueueWorld) -> None:
    async with world.sessions() as session:
        await sql.limit_statement_time(session, 0.05)
        assert await session.scalar(text("SHOW statement_timeout")) == "50ms"
        await session.rollback()
        assert await session.scalar(text("SHOW statement_timeout")) == "0"


async def test_only_the_exporter_reads_the_queue() -> None:
    """However many workers run, each value appears once."""
    for registry in (WorkerMetrics().registry, ApiMetrics().registry):
        names = {name.partition("{")[0] for name in samples(registry)}
        assert not {name for name in names if name.startswith(("queue_", "oldest_"))}
