"""Lost and duplicate events on known data."""

import pytest

from loadtest.correctness import Arrival, compare

BOTH = {"a": [1, 2], "b": [1, 2]}
ALL: list[Arrival] = [("a", 1), ("a", 2), ("b", 1), ("b", 2)]


@pytest.mark.parametrize(
    ("accepted", "received", "lost", "duplicates", "lost_ids"),
    [
        pytest.param(BOTH, ALL, 0, 0, [], id="nothing lost"),
        pytest.param(BOTH, ALL[:2], 2, 0, ["b"], id="one event lost everywhere"),
        pytest.param(BOTH, ALL[:3], 1, 0, ["b"], id="lost at one of two endpoints"),
        pytest.param(BOTH, [*ALL, ("a", 1)], 0, 1, [], id="duplicate at the same endpoint"),
        pytest.param(BOTH, [*ALL, ("a", 1), ("a", 1)], 0, 2, [], id="three times is two too many"),
        # The duplicate of one delivery must not hide the loss of another.
        pytest.param(BOTH, [*ALL[:3], ("a", 1)], 1, 1, ["b"], id="lost and duplicate"),
        pytest.param({"a": [1, 2]}, ALL[:2], 0, 0, [], id="two endpoints are no duplicate"),
        pytest.param({"a": []}, [], 0, 0, [], id="event without endpoints"),
        pytest.param({}, [], 0, 0, [], id="nothing at all"),
        # Endpoint 0 is a slow one. Nobody expects it to be done.
        pytest.param({"a": [1]}, [("a", 1), ("a", 0), ("a", 0)], 0, 0, [], id="slow endpoint"),
    ],
)
def test_known_data(
    accepted: dict[str, list[int]],
    received: list[Arrival],
    lost: int,
    duplicates: int,
    lost_ids: list[str],
) -> None:
    found = compare(accepted, received)
    assert (found.lost, found.duplicates, found.lost_ids) == (lost, duplicates, lost_ids)
    assert found.accepted_events == len(accepted)
    assert found.expected_arrivals == sum(len(ends) for ends in accepted.values())
    assert found.unconfirmed_arrivals == 0


def test_requests_without_an_answer() -> None:
    """The event was stored and delivered, but its 202 got lost. That is neither lost nor wrong."""
    found = compare({"a": [1]}, [("a", 1), ("x", 1), ("x", 1)], unanswered=1)
    assert (found.lost, found.duplicates) == (0, 0)
    assert (found.unanswered_requests, found.unconfirmed_arrivals) == (1, 2)


def test_only_a_few_ids_are_kept() -> None:
    found = compare({f"e{number:03}": [1] for number in range(500)}, [])
    assert found.lost == 500
    assert found.lost_ids == [f"e{number:03}" for number in range(20)]
