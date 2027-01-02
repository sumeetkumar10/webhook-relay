"""Watches a run from outside: CPU, memory, the queue, and the metrics of the service."""

import asyncio
import time
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from statistics import mean
from typing import Any

import httpx
from prometheus_client.parser import text_string_to_metric_families
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from loadtest.stack import METRICS_PORT, Container
from webhook_relay.clock import SystemClock
from webhook_relay.database import Database
from webhook_relay.errors import DatabaseUnavailableError
from webhook_relay.repositories import queue_metrics

CGROUPS = Path("/sys/fs/cgroup")
SECOND = 1.0
SCRAPE_SECONDS = 5.0
CONNECTIONS = text(
    "SELECT count(*) FROM pg_stat_activity"
    " WHERE datname = current_database() AND pid <> pg_backend_pid()"
)

type Scrape = dict[str, float]


@dataclass(frozen=True)
class HostTime:
    """CPU time of the whole machine since its start, in ticks."""

    total: int
    idle: int
    stolen: int

    @classmethod
    def now(cls) -> "HostTime":
        with open("/proc/stat") as file:
            ticks = [int(value) for value in file.readline().split()[1:9]]
        return cls(sum(ticks), ticks[3] + ticks[4], ticks[7])


@dataclass(frozen=True)
class Sample:
    at: float
    host: HostTime
    # Container id to CPU seconds since its start.
    cpu: dict[str, float]


@dataclass(frozen=True)
class QueueReading:
    at: float
    due: int
    in_flight: int
    oldest_age: float
    connections: int


@dataclass
class Sampler:
    database: Database | None
    samples: list[Sample] = field(default_factory=list)
    queue: list[QueueReading] = field(default_factory=list)
    services: dict[str, str] = field(default_factory=dict)
    peak_memory: dict[str, int] = field(default_factory=dict)
    # The newest scrape of every container, also of those that are gone.
    scrapes: dict[str, Scrape] = field(default_factory=dict)
    busy_slots: list[tuple[float, float]] = field(default_factory=list)
    _addresses: dict[str, str] = field(default_factory=dict)

    def watch(self, containers: list[Container]) -> None:
        for container in containers:
            self.services[container.id] = container.service
            if container.service in {"api", "worker", "metrics"}:
                self._addresses[container.id] = container.address

    async def run(self) -> None:
        next_scrape = 0.0
        while True:
            started = time.time()
            self._read_machine(started)
            await self._read_queue()
            if started >= next_scrape:
                await self.scrape()
                next_scrape = started + SCRAPE_SECONDS
            await asyncio.sleep(max(0.0, started + SECOND - time.time()))

    def _read_machine(self, now: float) -> None:
        cpu = {}
        for container in self.services:
            folder = _cgroup(container)
            # A container can end at any moment.
            with suppress(OSError):
                usage = (folder / "cpu.stat").read_text().split(maxsplit=2)[1]
                cpu[container] = int(usage) / 1e6
                self.peak_memory[container] = int((folder / "memory.peak").read_text())
        self.samples.append(Sample(now, HostTime.now(), cpu))

    async def _read_queue(self) -> None:
        if self.database is None:
            return
        now = SystemClock().now()
        with suppress(DatabaseUnavailableError, SQLAlchemyError):
            state, connections = await self.database.transaction(
                lambda session: _queue_state(session, now)
            )
            age = (now - state.oldest_due_at).total_seconds() if state.oldest_due_at else 0.0
            self.queue.append(
                QueueReading(now.timestamp(), state.due, state.in_flight, age, connections)
            )

    async def scrape(self) -> dict[str, Scrape]:
        """Read all processes that show metrics. One that is gone keeps its last values."""
        async with httpx.AsyncClient(trust_env=False, timeout=2) as client:

            async def read(container: str, address: str) -> None:
                with suppress(httpx.HTTPError):
                    response = await client.get(f"http://{address}:{METRICS_PORT}/metrics")
                    self.scrapes[container] = {
                        f"{sample.name}{sorted(sample.labels.items())}": sample.value
                        for family in text_string_to_metric_families(response.text)
                        for sample in family.samples
                        if not sample.name.endswith("_bucket")
                    }

            await asyncio.gather(*(read(*item) for item in self._addresses.items()))
        busy = [
            scrape.get("webhook_relay_send_slots_busy[]", 0)
            for container, scrape in self.scrapes.items()
            if self.services[container] == "worker"
        ]
        if busy:
            self.busy_slots.append((time.time(), sum(busy)))
        return dict(self.scrapes)

    def resources(self, start: float, end: float) -> dict[str, Any]:
        """CPU as a share of one core for each service, and of the whole machine."""
        inside = [item for item in self.samples if start <= item.at <= end]
        if len(inside) < 2:
            return {}
        first, last = inside[0], inside[-1]
        seconds = last.at - first.at
        cpu: dict[str, float] = {}
        for container, service in self.services.items():
            # A container that started or ended meanwhile counts for the time it was there.
            values = [item.cpu[container] for item in inside if container in item.cpu]
            if values:
                before = first.cpu.get(container, 0.0)
                cpu[service] = cpu.get(service, 0.0) + (values[-1] - before) / seconds
        total = last.host.total - first.host.total
        memory: dict[str, int] = {}
        for container, peak in self.peak_memory.items():
            service = self.services[container]
            memory[service] = memory.get(service, 0) + round(peak / 1024**2)
        return {
            "seconds": round(seconds, 1),
            "cpu_cores": {name: round(value, 3) for name, value in sorted(cpu.items())},
            "machine_busy": round(1 - (last.host.idle - first.host.idle) / total, 3),
            "stolen": round((last.host.stolen - first.host.stolen) / total, 4),
            "peak_memory_mib": memory,
        }

    def queue_summary(self, start: float, end: float) -> dict[str, Any]:
        inside = [item for item in self.queue if start <= item.at <= end]
        busy = [value for at, value in self.busy_slots if start <= at <= end]
        if not inside:
            return {}
        return {
            # Every fifth reading is enough to draw the run again.
            "over_time": [
                [round(item.at - start, 1), item.due, item.in_flight, round(item.oldest_age, 2)]
                for item in inside[::5]
            ],
            "most_due": max(item.due for item in inside),
            "oldest_age": round(max(item.oldest_age for item in inside), 2),
            "mean_in_flight": round(mean(item.in_flight for item in inside), 1),
            "most_connections": max(item.connections for item in inside),
            "mean_busy_slots": round(mean(busy), 1) if busy else None,
        }


async def _queue_state(
    session: AsyncSession, now: datetime
) -> tuple[queue_metrics.QueueState, int]:
    state = await queue_metrics.read_state(session, now)
    connections: int = (await session.scalars(CONNECTIONS)).one()
    return state, connections


def _cgroup(container: str) -> Path:
    """Where Docker keeps the numbers of a container: with its own driver, or with systemd."""
    own = CGROUPS / "docker" / container
    return own if own.exists() else CGROUPS / "system.slice" / f"docker-{container}.scope"


def difference(before: dict[str, Scrape], after: dict[str, Scrape], name: str) -> dict[str, float]:
    """How much a counter of all workers together went up, by the value of its only label."""
    found: dict[str, float] = {}
    for container, scrape in after.items():
        for key, value in scrape.items():
            metric, _, labels = key.partition("[")
            if metric == f"webhook_relay_{name}":
                label = labels.split("'")[3] if "'" in labels else ""
                change = value - before.get(container, {}).get(key, 0.0)
                found[label] = found.get(label, 0.0) + change
    return found
