"""All metrics of the API and the workers, and the port that shows them. See PLAN.md section 7.12.

Labels hold only values from short fixed lists. Never an id, a URL, a host or anything else that a
customer chose. The queue exporter has its own metrics, in services/queue_metrics.py.
"""

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    ProcessCollector,
    disable_created_metrics,
    start_http_server,
)

from webhook_relay.models import ErrorType

PREFIX = "webhook_relay"
NO_REASON = "none"
FAILURE_REASONS = ("attempts_exhausted", "secret_error", "gone", "endpoint_disabled")
ATTEMPT_RESULTS = ("succeeded", *ErrorType)
# Clients can invent any other method.
METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"})

MINUTE, HOUR, DAY = 60, 3600, 86_400

# PLAN.md section 7.12 has the reasons. A value above the last bucket can only be seen as "more".
HTTP_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30)
CLAIM_BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
WAIT_BUCKETS = (
    *(0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 15),
    *(MINUTE, 5 * MINUTE, 15 * MINUTE, HOUR, 6 * HOUR, DAY),
)
DELIVER_BUCKETS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 45)
ARRIVAL_BUCKETS = (
    *(0.05, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 15),
    *(MINUTE, 5 * MINUTE, 15 * MINUTE, HOUR, 6 * HOUR, DAY, 3 * DAY, 10 * DAY),
)

# Otherwise every counter and histogram gets a second series with the time of its creation.
disable_created_metrics()  # type: ignore[no-untyped-call]


def new_registry() -> CollectorRegistry:
    """A registry for one process, with its CPU, memory and open files."""
    registry = CollectorRegistry()
    ProcessCollector(registry=registry)
    return registry


class ApiMetrics:
    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or new_registry()
        self._requests = Counter(
            f"{PREFIX}_http_requests_total",
            "Requests answered by the API.",
            ["method", "route", "status"],
            registry=self.registry,
        )
        self._request_seconds = Histogram(
            f"{PREFIX}_http_request_duration_seconds",
            "From the start of a request to the end of its response.",
            ["route"],
            buckets=HTTP_BUCKETS,
            registry=self.registry,
        )
        self._accepted = Counter(
            f"{PREFIX}_events_accepted_total",
            "Events answered with 202. Repeated ones were stored by an earlier request.",
            ["result"],
            registry=self.registry,
        )
        self._deliveries = Counter(
            f"{PREFIX}_deliveries_created_total",
            "Deliveries created for new events.",
            registry=self.registry,
        )
        for result in ("new", "repeated"):
            self._accepted.labels(result)

    def request(self, method: str, route: str, status: int, seconds: float) -> None:
        """The route must be the template, never the path of the request."""
        known = method if method in METHODS else "other"
        self._requests.labels(known, route, str(status)).inc()
        self._request_seconds.labels(route).observe(seconds)

    def event_accepted(self, *, repeated: bool, deliveries: int) -> None:
        """Call it only after the commit."""
        self._accepted.labels("repeated" if repeated else "new").inc()
        if not repeated:
            self._deliveries.inc(deliveries)


class WorkerMetrics:
    """Everything about results is counted after its commit, never before."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or new_registry()
        self._attempts = Counter(
            f"{PREFIX}_attempts_total",
            "Finished attempts: succeeded, or why not.",
            ["result"],
            registry=self.registry,
        )
        self._outcomes = Counter(
            f"{PREFIX}_delivery_outcomes_total",
            "What happened to a delivery: succeeded, will be retried, or failed for good.",
            ["outcome", "reason"],
            registry=self.registry,
        )
        self._due_to_claimed = Histogram(
            f"{PREFIX}_due_to_claimed_seconds",
            "How long a due delivery waited until a claim took it.",
            buckets=WAIT_BUCKETS,
            registry=self.registry,
        )
        self._claimed_to_recorded = Histogram(
            f"{PREFIX}_claimed_to_recorded_seconds",
            "From the start of the claim to the result, with the request in between.",
            ["outcome"],
            buckets=DELIVER_BUCKETS,
            registry=self.registry,
        )
        self._accepted_to_succeeded = Histogram(
            f"{PREFIX}_accepted_to_succeeded_seconds",
            "From accepting an event to its successful delivery. Without replayed deliveries.",
            buckets=ARRIVAL_BUCKETS,
            registry=self.registry,
        )
        self._claim_seconds = Histogram(
            f"{PREFIX}_claim_duration_seconds",
            "Duration of one claim, including the wait for a connection and for Postgres.",
            ["result"],
            buckets=CLAIM_BUCKETS,
            registry=self.registry,
        )
        self._slots = Gauge(
            f"{PREFIX}_send_slots", "Send slots of this worker.", registry=self.registry
        )
        self._busy_slots = Gauge(
            f"{PREFIX}_send_slots_busy", "Send slots in use.", registry=self.registry
        )
        self._reclaimed = Counter(
            f"{PREFIX}_leases_reclaimed_total",
            "Expired leases that the sweeper of this worker ended.",
            ["outcome"],
            registry=self.registry,
        )
        self._dropped = Counter(
            f"{PREFIX}_results_dropped_total",
            "Late or repeated writes that changed nothing, because the claim was over.",
            ["kind"],
            registry=self.registry,
        )
        self._released = Counter(
            f"{PREFIX}_deliveries_released_total",
            "Claimed deliveries that were given back unsent.",
            registry=self.registry,
        )
        # Every combination starts at 0, so that the first failure shows up in a rate.
        for result in ATTEMPT_RESULTS:
            self._attempts.labels(result)
        for outcome in ("succeeded", "retry"):
            self._outcomes.labels(outcome, NO_REASON)
        for reason in FAILURE_REASONS:
            self._outcomes.labels("failed", reason)
        for outcome in ("succeeded", "failed"):
            self._claimed_to_recorded.labels(outcome)
        for result in ("claimed", "raced", "nothing", "error"):
            self._claim_seconds.labels(result)
        for outcome in ("retry", "failed"):
            self._reclaimed.labels(outcome)
        for kind in ("result", "release"):
            self._dropped.labels(kind)

    def watch_slots(self, total: int, busy: Callable[[], int]) -> None:
        """The function runs in the thread of the listener, at every scrape."""
        self._slots.set(total)
        self._busy_slots.set_function(busy)

    def claim(self, result: str, seconds: float) -> None:
        """The result is claimed, raced, nothing or error.

        Raced: the customer was locked, but another worker had been faster. Nothing: no customer
        could be locked, because nothing is due, all of it is at its limit, or another worker holds
        it.
        """
        self._claim_seconds.labels(result).observe(seconds)

    def waited(self, due_at: datetime, claimed_at: datetime) -> None:
        self._due_to_claimed.observe(_seconds(due_at, claimed_at))

    def attempt(self, result: str, claimed_at: datetime, recorded_at: datetime) -> None:
        self._attempts.labels(result).inc()
        outcome = "succeeded" if result == "succeeded" else "failed"
        self._claimed_to_recorded.labels(outcome).observe(_seconds(claimed_at, recorded_at))

    def outcome(self, outcome: str, reason: str | None = None, count: int = 1) -> None:
        self._outcomes.labels(outcome, reason or NO_REASON).inc(count)

    def arrived(self, accepted_at: datetime, recorded_at: datetime) -> None:
        self._accepted_to_succeeded.observe(_seconds(accepted_at, recorded_at))

    def reclaimed(self, *, failed: bool) -> None:
        """A crashed attempt never comes back to the worker that made it, so it is counted here."""
        self._attempts.labels(ErrorType.WORKER_CRASH).inc()
        self._reclaimed.labels("failed" if failed else "retry").inc()
        if failed:
            self.outcome("failed", "attempts_exhausted")
        else:
            self.outcome("retry")

    def dropped(self, kind: str) -> None:
        self._dropped.labels(kind).inc()

    def released(self) -> None:
        self._released.inc()


def _seconds(start: datetime, end: datetime) -> float:
    # Clocks can be set back. A negative duration would make the sum of a histogram go down.
    return max(0.0, (end - start).total_seconds())


class MetricsPortError(Exception):
    """The metrics port cannot be opened."""


def start_listener(registry: CollectorRegistry, host: str, port: int | None) -> Callable[[], None]:
    """Answer scrapes in a thread of its own. Returns a function that stops it.

    Never a route of the public API. Without a port nothing listens.
    """
    if port is None:
        return lambda: None
    try:
        server, thread = start_http_server(port, host, registry)
    except OSError as error:
        raise MetricsPortError(f"Cannot open the metrics port {port}: {error.strerror}") from error

    def stop() -> None:
        server.shutdown()
        server.server_close()
        thread.join()

    return stop


@contextmanager
def listening(registry: CollectorRegistry, host: str, port: int | None) -> Iterator[None]:
    stop = start_listener(registry, host, port)
    try:
        yield
    finally:
        stop()


def all_buckets() -> dict[str, Sequence[float]]:
    """For the table in PLAN.md section 7.12, which a test compares with these."""
    return {
        "http_request_duration_seconds": HTTP_BUCKETS,
        "due_to_claimed_seconds": WAIT_BUCKETS,
        "claimed_to_recorded_seconds": DELIVER_BUCKETS,
        "accepted_to_succeeded_seconds": ARRIVAL_BUCKETS,
        "claim_duration_seconds": CLAIM_BUCKETS,
    }
