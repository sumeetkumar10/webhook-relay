"""Percentiles, rates and the rules for conclusions, on lists with known answers."""

import json
import math
from datetime import datetime, timedelta

import pytest
from queue_world import START

from loadtest.statistics import (
    Distribution,
    QueueSample,
    Spread,
    claiming_is_a_bottleneck,
    distribution,
    falls_behind,
    middle_rate,
    spread,
    whole_rate,
)


def at(*seconds: float) -> list[datetime]:
    return [START + timedelta(seconds=value) for value in seconds]


def test_percentiles() -> None:
    hundred = distribution(number / 1000 for number in range(1, 101))
    assert [hundred.percentile(share) for share in (0.5, 0.95, 0.99, 1)] == [50, 95, 99, 100]
    assert distribution([0.007]).percentile(0.5) == 7
    assert distribution([0.007]).percentile(0.99) == 7
    assert distribution([]).percentile(0.5) is None
    # The order does not matter, and equal values count each.
    assert distribution([0.3, 0.1, 0.1, 0.2]).percentile(0.5) == 100


def test_unfinished_deliveries_are_later_than_all_others() -> None:
    """Leaving them out would make a run look better the worse it was."""
    found = distribution([*[0.1] * 94, *[None] * 6])
    assert (found.total, found.unfinished) == (100, 6)
    assert found.percentile(0.5) == 100
    assert found.percentile(0.94) == 100
    assert found.percentile(0.95) == math.inf
    assert distribution([None]).percentile(0.5) == math.inf


def test_what_is_saved_gives_the_same_percentiles() -> None:
    found = distribution([0.0014, 0.9994, 1.0049, 12.3456, None])
    assert found.counts == {1: 1, 999: 1, 1000: 1, 12350: 1}
    again = Distribution.from_json(json.loads(json.dumps(found.as_json())))
    assert again == found


def test_negative_durations_become_zero() -> None:
    assert distribution([-0.5]).counts == {0: 1}


def test_middle_rate_leaves_out_the_start_and_the_tail() -> None:
    # One per second for 80 seconds, with a slow start and a long tail.
    steady = [100 + number for number in range(81)]
    times = at(*[number * 10 for number in range(10)], *steady, *[1000 + n for n in range(10)])
    found = middle_rate(times)
    assert found == pytest.approx(1.0, abs=0.12)
    assert middle_rate(list(reversed(times))) == found
    assert middle_rate(at(*range(100))) == 1
    assert middle_rate(at(1)) is None
    assert middle_rate([]) is None
    assert middle_rate(at(*[5] * 20)) is None


def test_whole_rate() -> None:
    assert whole_rate(at(0, 1, 2), at(2, 3, 4)) == 3 / 4
    assert whole_rate([], at(1)) is None
    assert whole_rate(at(1), at(1)) is None


def test_spread() -> None:
    assert spread([3, 1, 2, 9, 4]) == Spread(3, 1, 9)
    assert spread([2]) == Spread(2, 2, 2)
    assert spread([]) is None
    # Never the median of the runs that happen to have a value.
    assert spread([1, None, 3]) is None
    assert spread([100, math.inf, 120]) == Spread(120, 100, math.inf)


def queue(*ages: float) -> list[QueueSample]:
    """One sample per second of a step of 30 seconds, with one age for each third."""
    return [QueueSample(second, 10, ages[min(2, second // 10)]) for second in range(31)]


@pytest.mark.parametrize(
    ("ages", "expected"),
    [
        ((0.3, 0.4, 0.5), False),  # only the wait for the next poll
        ((1, 4, 9), True),
        ((9, 8, 3), False),  # a jam that clears
        ((0, 0.5, 1.9), False),
        ((3, 3, 3), False),  # late, but not getting worse
    ],
)
def test_falls_behind(ages: tuple[float, float, float], expected: bool) -> None:
    assert falls_behind(queue(*ages), 30) is expected


def test_a_step_without_samples_is_an_error() -> None:
    with pytest.raises(ValueError, match="needs samples"):
        falls_behind(queue(1, 2, 3)[:12], 30)


@pytest.mark.parametrize(
    ("one", "many", "empty_one", "empty_many", "expected"),
    [
        ([50, 52, 54], [70, 72, 74], [9, 9, 9], [1, 1, 1], True),
        ([50, 52, 54], [53, 55, 57], [9, 9, 9], [1, 1, 1], False),  # less than 10%
        ([50, 52, 71], [70, 72, 74], [9, 9, 9], [1, 1, 1], False),  # ranges overlap
        ([50, 52, 54], [70, 72, 74], [1, 1, 1], [1, 1, 1], False),  # not because of claims
        ([70, 72, 74], [50, 52, 54], [9, 9, 9], [1, 1, 1], False),  # the other way round
        ([], [70], [], [1], None),
    ],
)
def test_bottleneck_rule(
    one: list[float],
    many: list[float],
    empty_one: list[float],
    empty_many: list[float],
    expected: bool | None,
) -> None:
    assert claiming_is_a_bottleneck(one, many, empty_one, empty_many) is expected
