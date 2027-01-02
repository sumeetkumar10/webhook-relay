"""Percentiles, rates and the rules for conclusions. Pure functions.

A distribution keeps how many deliveries took each number of milliseconds (each 10 ms above one
second). Every percentile can be computed from it again. Deliveries that did not finish are part of
it: they are later than all others.
"""

import math
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime
from statistics import mean, median

FINE_BELOW_MS = 1000
COARSE_MS = 10


@dataclass(frozen=True)
class Distribution:
    # Milliseconds to number of deliveries.
    counts: dict[int, int]
    unfinished: int = 0

    @property
    def total(self) -> int:
        return sum(self.counts.values()) + self.unfinished

    def percentile(self, share: float) -> float | None:
        """Nearest rank, in milliseconds. Infinite if that delivery never finished."""
        if not self.total:
            return None
        rank = max(1, math.ceil(share * self.total - 1e-9))
        seen = 0
        for value in sorted(self.counts):
            seen += self.counts[value]
            if seen >= rank:
                return value
        return math.inf

    def as_json(self) -> dict[str, object]:
        counts = {str(value): self.counts[value] for value in sorted(self.counts)}
        return {"counts": counts, "unfinished": self.unfinished}

    @classmethod
    def from_json(cls, data: dict[str, object]) -> "Distribution":
        counts, unfinished = data["counts"], data["unfinished"]
        assert isinstance(counts, dict)
        assert isinstance(unfinished, int)
        return cls({int(value): count for value, count in counts.items()}, unfinished)


def distribution(seconds: Iterable[float | None]) -> Distribution:
    """None stands for a delivery that did not finish."""
    counts: Counter[int] = Counter()
    unfinished = 0
    for value in seconds:
        if value is None:
            unfinished += 1
            continue
        milliseconds = max(0, round(value * 1000))
        if milliseconds >= FINE_BELOW_MS:
            milliseconds = round(milliseconds / COARSE_MS) * COARSE_MS
        counts[milliseconds] += 1
    return Distribution(dict(counts), unfinished)


def middle_rate(finished: Sequence[datetime]) -> float | None:
    """Deliveries per second between the first and the last tenth of all results.

    The first tenth is the start of the workers, the last one the tail of the slowest endpoints.
    """
    ordered = sorted(finished)
    first, last = len(ordered) // 10, len(ordered) - 1 - len(ordered) // 10
    if last <= first:
        return None
    seconds = (ordered[last] - ordered[first]).total_seconds()
    return (last - first) / seconds if seconds > 0 else None


def whole_rate(claimed: Sequence[datetime], finished: Sequence[datetime]) -> float | None:
    """Deliveries per second from the first claim to the last result."""
    if not claimed or not finished:
        return None
    seconds = (max(finished) - min(claimed)).total_seconds()
    return len(finished) / seconds if seconds > 0 else None


@dataclass(frozen=True)
class QueueSample:
    """The queue at one moment, in seconds since the start of a step."""

    at: float
    due: int
    oldest_age: float


def falls_behind(samples: Sequence[QueueSample], seconds: float) -> bool:
    """Whether the queue was still growing at the end of a step of the ramp.

    Work that waits longer than 2 seconds waits for more than the next poll. It must also grow from
    the middle third of the step to the last one, because a short jam that clears is no overload.
    """
    middle = [item for item in samples if seconds / 3 <= item.at < seconds * 2 / 3]
    last = [item for item in samples if seconds * 2 / 3 <= item.at <= seconds]
    if not middle or not last:
        raise ValueError("A step needs samples in its middle and last third")
    oldest = mean(item.oldest_age for item in last)
    return oldest > 2 and oldest > mean(item.oldest_age for item in middle)


@dataclass(frozen=True)
class Spread:
    median: float
    lowest: float
    highest: float


def spread(values: Sequence[float | None]) -> Spread | None:
    """The median and the range of several runs. None if a run has no value."""
    known = [value for value in values if value is not None]
    if not known or len(known) < len(values):
        return None
    return Spread(median(known), min(known), max(known))


def claiming_is_a_bottleneck(
    one_customer: Sequence[float],
    many_customers: Sequence[float],
    empty_one: Sequence[float],
    empty_many: Sequence[float],
) -> bool | None:
    """The rule of PLAN.md section 11, fixed before the first result. None without results.

    Claiming per customer is a bottleneck on this machine if many customers are at least 10% faster
    in the median, the ranges do not overlap, and one customer has more empty claims. Both kinds of
    empty claims count: a worker that finds the customer locked skips it and finds nothing.
    """
    if not (one_customer and many_customers and empty_one and empty_many):
        return None
    return (
        median(many_customers) >= 1.1 * median(one_customer)
        and min(many_customers) > max(one_customer)
        and median(empty_one) > median(empty_many)
    )
