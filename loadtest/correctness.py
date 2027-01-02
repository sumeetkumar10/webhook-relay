"""Finds lost and duplicate events. Pure functions, tested on known data."""

from collections import Counter
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass

# An event and the number of a healthy endpoint that should get it.
type Arrival = tuple[str, int]

SHOWN_IDS = 20


@dataclass(frozen=True)
class Correctness:
    accepted_events: int
    expected_arrivals: int
    lost: int
    # Arrivals after the first one of the same event at the same endpoint.
    duplicates: int
    # Requests without a clear answer. Nobody can know whether these events were accepted.
    unanswered_requests: int
    # Arrivals of events that no 202 confirmed. They belong to unanswered requests.
    unconfirmed_arrivals: int
    # Only to look for the reason. At most a few.
    lost_ids: list[str]


def compare(
    accepted: Mapping[str, Collection[int]], received: Iterable[Arrival], unanswered: int = 0
) -> Correctness:
    """Compare accepted events, each with its healthy endpoints, with what the receiver counted.

    The same event at two endpoints is two deliveries, not a duplicate. Arrivals at an endpoint that
    was not expected for an accepted event are ignored: those are the slow endpoints.
    """
    expected = {(event, endpoint) for event, ends in accepted.items() for endpoint in ends}
    counted = Counter(received)
    lost = sorted(expected - counted.keys())
    return Correctness(
        accepted_events=len(accepted),
        expected_arrivals=len(expected),
        lost=len(lost),
        duplicates=sum(counted[arrival] - 1 for arrival in expected if counted[arrival] > 1),
        unanswered_requests=unanswered,
        unconfirmed_arrivals=sum(
            count for (event, _), count in counted.items() if event not in accepted
        ),
        lost_ids=sorted({event for event, _ in lost})[:SHOWN_IDS],
    )
