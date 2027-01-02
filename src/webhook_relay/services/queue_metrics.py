"""Keeps the state of the queue in memory for scrapes. See PLAN.md section 7.12.

A scrape never waits for Postgres. It shows what the last refresh found, or nothing at all if that
refresh failed: an old number would look like a healthy queue.
"""

import asyncio
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime

from prometheus_client import CollectorRegistry, Counter
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.clock import Clock
from webhook_relay.database import Database
from webhook_relay.errors import DatabaseUnavailableError
from webhook_relay.metrics import PREFIX
from webhook_relay.repositories import queue_metrics
from webhook_relay.repositories.queue_metrics import QueueState

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Reading:
    state: QueueState
    at: datetime


class QueueMetrics(Collector):
    """Read by the thread of the listener, so every change is one assignment."""

    def __init__(self, registry: CollectorRegistry) -> None:
        self._reading: _Reading | None = None
        self._last_success: datetime | None = None
        self._failures = Counter(
            f"{PREFIX}_queue_refresh_failures_total",
            "Times that the state of the queue could not be read from Postgres.",
            registry=registry,
        )
        registry.register(self)

    def update(self, state: QueueState, at: datetime) -> None:
        self._last_success = at
        self._reading = _Reading(state, at)

    def failed(self) -> None:
        self._reading = None
        self._failures.inc()

    def collect(self) -> Iterator[GaugeMetricFamily]:
        reading, last_success = self._reading, self._last_success
        deliveries = GaugeMetricFamily(
            f"{PREFIX}_queue_deliveries",
            "Unfinished deliveries. Due and scheduled stop counting at"
            f" {queue_metrics.COUNT_CAP}, which means this many or more.",
            labels=["state"],
        )
        age = GaugeMetricFamily(
            f"{PREFIX}_oldest_due_age_seconds",
            "How long the oldest due delivery has been waiting. 0 if none is due.",
        )
        refreshed = GaugeMetricFamily(
            f"{PREFIX}_queue_last_refresh_timestamp_seconds",
            "When the state of the queue was last read.",
        )
        if reading is not None:
            state, oldest = reading.state, reading.state.oldest_due_at
            deliveries.add_metric(["due"], state.due)
            deliveries.add_metric(["scheduled"], state.scheduled)
            deliveries.add_metric(["in_flight"], state.in_flight)
            age.add_metric([], (reading.at - oldest).total_seconds() if oldest else 0)
        if last_success is not None:
            refreshed.add_metric([], last_success.timestamp())
        yield from (deliveries, age, refreshed)


class QueueMetricsService:
    def __init__(
        self,
        database: Database,
        clock: Clock,
        metrics: QueueMetrics,
        *,
        interval_seconds: float,
        statement_timeout_seconds: float,
    ) -> None:
        self._database = database
        self._clock = clock
        self._metrics = metrics
        self._interval_seconds = interval_seconds
        self._statement_timeout_seconds = statement_timeout_seconds
        self._stopping = asyncio.Event()

    def stop(self) -> None:
        self._stopping.set()

    async def run(self) -> None:
        while not self._stopping.is_set():
            await self.refresh()
            try:
                async with asyncio.timeout(self._interval_seconds):
                    await self._stopping.wait()
            except TimeoutError:
                pass

    async def refresh(self) -> None:
        now = self._clock.now()
        try:
            self._metrics.update(await self._read(now), now)
        except DatabaseUnavailableError:
            self._metrics.failed()  # already logged
        except Exception:
            self._metrics.failed()
            logger.exception("Reading the state of the queue failed")

    async def _read(self, now: datetime) -> QueueState:
        timeout = self._statement_timeout_seconds

        async def work(session: AsyncSession) -> QueueState:
            await queue_metrics.limit_statement_time(session, timeout)
            return await queue_metrics.read_state(session, now)

        return await self._database.transaction(work)
