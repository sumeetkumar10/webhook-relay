"""Measures how slow endpoints affect healthy ones. Run by hand, pytest does not collect it:

    uv run python tests/measure_isolation.py one-slow-endpoint
    uv run python tests/measure_isolation.py one-slow-customer

The same events at the same times in three cases: nobody is slow, slow with limits, slow without
limits. The numbers compare these cases on one machine. They say nothing about capacity. See
PLAN.md section 7.10.
"""

import argparse
import asyncio
import os
import platform
import subprocess
import tempfile
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from statistics import median
from uuid import UUID

from alembic import command
from conftest import alembic_config, temporary_database
from queue_world import QueueWorld, queue_world
from receivers import Request, answer, running_receiver
from sqlalchemy import text
from worker_world import worker_process, worker_settings

from webhook_relay.clock import SystemClock
from webhook_relay.database import Database
from webhook_relay.services.events import EventService
from webhook_relay.settings import DatabaseSettings, WorkerSettings, load_settings

ANSWER_SECONDS = 0.02
# A healthy delivery that is not done this long after the last event counts as unfinished.
PATIENCE_SECONDS = 10.0
# The run waits this long for all of them, so that the percentiles leave none out.
WAIT_SECONDS = 60.0


@dataclass(frozen=True)
class Case:
    name: str
    is_slow: bool
    limits: tuple[int, int]


CASES = (
    Case("1. No slow endpoint", False, (5, 20)),
    Case("2. Slow, with limits", True, (5, 20)),
    Case("3. Slow, without limits", True, (1000, 1000)),
)


@dataclass(frozen=True)
class Source:
    """A customer, and how many events it sends per second."""

    rate: float
    healthy_endpoints: int
    tested_endpoints: int = 0


# The tested endpoints are the ones that are slow in cases 2 and 3.
SCENARIOS = {
    "one-slow-endpoint": (Source(8, 1, 1), Source(8, 1), Source(8, 1), Source(8, 1)),
    "one-slow-customer": (Source(1, 0, 20), Source(8, 1)),
}


@dataclass(frozen=True)
class Group:
    """The healthy deliveries of one run that belong together."""

    seconds: list[float]
    unfinished: int
    missing: int

    def percentile(self, share: float) -> float | None:
        """None if a delivery never finished, because the number would look better than it was."""
        if self.missing:
            return None
        ordered = sorted(self.seconds)
        return ordered[min(len(ordered) - 1, int(len(ordered) * share))]


@dataclass(frozen=True)
class Run:
    groups: dict[str, Group]
    most_slots: int
    sender_delay: float


async def respond_quickly(request: Request, writer: asyncio.StreamWriter) -> None:
    await asyncio.sleep(ANSWER_SECONDS)
    await answer(200)(request, writer)


async def never_respond(_: Request, __: asyncio.StreamWriter) -> None:
    await asyncio.Event().wait()


async def run_case(
    database: DatabaseSettings, case: Case, sources: Sequence[Source], seconds: float
) -> Run:
    async with (
        queue_world(database, SystemClock()) as world,
        running_receiver(respond_quickly) as good,
        running_receiver(never_respond if case.is_slow else respond_quickly) as tested,
    ):
        senders: list[tuple[UUID, float]] = []
        groups: dict[str, list[UUID]] = {"the same customer": [], "other customers": []}
        tested_ids: list[UUID] = []
        for source in sources:
            customer_id = await world.customer()
            senders.append((customer_id, source.rate))
            name = "the same customer" if source.tested_endpoints else "other customers"
            for _ in range(source.healthy_endpoints):
                url = f"http://127.0.0.1:{good.port}/"
                groups[name].append(await world.endpoint(customer_id, url))
            for _ in range(source.tested_endpoints):
                url = f"http://127.0.0.1:{tested.port}/"
                tested_ids.append(await world.endpoint(customer_id, url))
        with tempfile.TemporaryDirectory() as folder:
            async with worker_process(
                settings_for(database, world, case, good.port, tested.port), Path(folder)
            ) as worker:
                while "Worker started" not in worker.text:  # noqa: ASYNC110
                    await asyncio.sleep(0.05)
                slots = SlotWatcher(world, tested_ids)
                watching = asyncio.create_task(slots.watch())
                start = time.perf_counter() + 0.5
                delay = max(
                    await asyncio.gather(
                        *(send(world, item, rate, start, seconds) for item, rate in senders)
                    )
                )
                end = SystemClock().now()
                healthy = [item for ids in groups.values() for item in ids]
                await wait_for(world, healthy)
                watching.cancel()
                await asyncio.wait({watching})
        query = text(
            "SELECT extract(epoch FROM completed_at - created_at)::float,"
            " extract(epoch FROM completed_at - :end)::float"
            " FROM deliveries WHERE endpoint_id = ANY(:ids)"
        )
        found = {}
        for name, ids in groups.items():
            if ids:
                async with world.sessions() as session:
                    rows = (await session.execute(query, {"ids": ids, "end": end})).all()
                done = [row[0] for row in rows if row[0] is not None]
                late = sum(row[1] is None or row[1] > PATIENCE_SECONDS for row in rows)
                found[name] = Group(done, late, len(rows) - len(done))
        return Run(found, slots.most, delay)


class SlotWatcher:
    """Remembers the most send slots that the tested endpoints held together."""

    def __init__(self, world: QueueWorld, endpoints: list[UUID]) -> None:
        self._world = world
        self._endpoints = endpoints
        self.most = 0

    async def watch(self) -> None:
        query = text(
            "SELECT count(*) FROM deliveries WHERE status = 'in_flight' AND endpoint_id = ANY(:ids)"
        )
        while True:
            async with self._world.sessions() as session:
                now = (await session.scalars(query, {"ids": self._endpoints})).one()
            self.most = max(self.most, now)
            await asyncio.sleep(0.25)


def settings_for(
    database: DatabaseSettings, world: QueueWorld, case: Case, *ports: int
) -> WorkerSettings:
    """The defaults of the worker, except for the limits. The tests use much shorter times."""
    defaults = WorkerSettings.model_fields
    values = {name: defaults[name].default for name in DEFAULTS}
    endpoint, customer = case.limits
    return worker_settings(
        database,
        world,
        *ports,
        **{
            **values,
            "max_in_flight_per_endpoint": endpoint,
            "max_in_flight_per_customer": customer,
        },
    )


# Everything that worker_settings() changes for tests.
DEFAULTS = (
    "database_timeout_seconds",
    "request_timeout_seconds",
    "connect_timeout_seconds",
    "result_timeout_seconds",
    "lease_seconds",
    "poll_interval_seconds",
    "sweep_interval_seconds",
    "backoff_base_seconds",
    "backoff_factor",
)


async def send(
    world: QueueWorld, customer_id: UUID, rate: float, start: float, seconds: float
) -> float:
    """Send events at fixed times, whatever the service does. Returns the longest delay."""
    events = EventService(Database(world.sessions, 5), SystemClock())
    longest = 0.0
    for number in range(round(seconds * rate)):
        due = start + number / rate
        await asyncio.sleep(max(0.0, due - time.perf_counter()))
        longest = max(longest, time.perf_counter() - due)
        await events.accept(customer_id, str(number), b"{}")
    return longest


async def wait_for(world: QueueWorld, endpoints: list[UUID]) -> None:
    """Wait until all these deliveries are done, or until it takes too long."""
    query = text(
        "SELECT count(*) FROM deliveries WHERE completed_at IS NULL AND endpoint_id = ANY(:ids)"
    )
    end = time.perf_counter() + WAIT_SECONDS
    while time.perf_counter() < end:
        async with world.sessions() as session:
            if not (await session.scalars(query, {"ids": endpoints})).one():
                return
        await asyncio.sleep(0.25)


def measure(server: DatabaseSettings, scenario: str, seconds: float, runs: int) -> None:
    results: dict[str, list[Run]] = {case.name: [] for case in CASES}
    for number in range(runs):
        # Another case first each time, so that a slow moment of the machine hits no case more.
        for case in (*CASES[number % 3 :], *CASES[: number % 3]):
            with temporary_database(server) as database:
                command.upgrade(alembic_config(database), "head")
                run = asyncio.run(run_case(database, case, SCENARIOS[scenario], seconds))
            results[case.name].append(run)
            print(f"run {number + 1}, {case.name}: {describe(run)}", flush=True)
    print(f"\n{scenario}, {runs} runs per case, median (lowest to highest):\n")
    print("| Case | Healthy endpoints of | p50 | p95 | Unfinished after 10 s | Slots held |")
    print("|---|---|---|---|---|---|")
    for name, done in results.items():
        slots = spread([run.most_slots for run in done], "")
        for group in done[0].groups:
            own = [run.groups[group] for run in done]
            total = len(own[0].seconds) + own[0].missing
            unfinished = spread([item.unfinished for item in own], f" of {total}")
            p50, p95 = (percentiles(own, share) for share in (0.5, 0.95))
            print(f"| {name} | {group} | {p50} | {p95} | {unfinished} | {slots} |")
    delay = max(run.sender_delay for done in results.values() for run in done)
    print(f"\nLongest delay of a sender: {delay * 1000:.0f} ms")


def percentiles(groups: list[Group], share: float) -> str:
    values = [group.percentile(share) for group in groups]
    known = [value * 1000 for value in values if value is not None]
    if len(known) < len(values):
        return f"none, some never finished in {len(values) - len(known)} runs"
    return spread(known, " ms")


def spread(values: Sequence[float], unit: str) -> str:
    if len(values) == 1:
        return f"{values[0]:,.0f}{unit}"
    return f"{median(values):,.0f}{unit} ({min(values):,.0f} to {max(values):,.0f})"


def describe(run: Run) -> str:
    parts = [
        f"{name} p50 {percentiles([group], 0.5)}, p95 {percentiles([group], 0.95)},"
        f" unfinished {group.unfinished}"
        for name, group in run.groups.items()
    ]
    return f"{'; '.join(parts)}; slots {run.most_slots}"


def print_environment(server: DatabaseSettings) -> None:
    async def version() -> str:
        async with queue_world(server, SystemClock()) as world, world.sessions() as session:
            return str(await session.scalar(text("SHOW server_version")))

    cpu = next(
        (line for line in Path("/proc/cpuinfo").read_text().splitlines() if "model name" in line),
        platform.processor(),
    )
    memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1024**3
    git = ["git", "describe", "--always", "--dirty"]
    commit = subprocess.run(git, capture_output=True, text=True, check=True).stdout.strip()
    print(f"CPU: {os.cpu_count()} x {cpu.split(':')[-1].strip()}, memory: {memory:.1f} GiB")
    print(f"Postgres {asyncio.run(version())}, Python {platform.python_version()}, commit {commit}")
    print("One worker with the default settings. Healthy receivers answer after 20 ms.")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario", choices=SCENARIOS)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--seconds", type=float, default=20, help="how long events are sent")
    arguments = parser.parse_args()
    server = load_settings(DatabaseSettings)
    print_environment(server)
    measure(server, arguments.scenario, arguments.seconds, arguments.runs)


if __name__ == "__main__":
    main()
