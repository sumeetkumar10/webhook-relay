from collections.abc import Callable
from datetime import timedelta

import pytest
from queue_world import retry_policy

from webhook_relay.retry import RetryPolicy

# The defaults. After the tenth attempt there is no other one.
PLAIN = [10, 40, 160, 640, 2560, 10240, 40960, 72000, 72000]
ALMOST_ONE = 1 - 2**-53


@pytest.mark.parametrize(("chance", "added"), [(0.0, 1.0), (0.5, 1.1), (ALMOST_ONE, 1.2)])
def test_default_backoff(chance: float, added: float) -> None:
    policy = retry_policy(random=lambda: chance)
    delays = [policy.delay(attempt) for attempt in range(1, 11)]
    assert delays[-1] is None
    assert delays[:-1] == [
        pytest.approx(timedelta(seconds=plain * added), abs=timedelta(microseconds=1))
        for plain in PLAIN
    ]


def test_each_delay_draws_a_new_number() -> None:
    numbers = iter([0.0, 1 / 2, 1 / 4])
    policy = retry_policy(random=lambda: next(numbers))
    assert [policy.delay(1) for _ in range(3)] == [
        timedelta(seconds=seconds) for seconds in (10, 11, 10.5)
    ]


@pytest.mark.parametrize(
    ("asked", "seconds"),
    [
        (0, 11),
        (10, 11),  # longer than the plain backoff, but not than the one with jitter
        (11, 11),
        (12, 12),
        (86_400, 86_400),
        (86_401, 86_400),
        (10**64, 86_400),
        (10**400, 86_400),  # too large for a float
    ],
)
def test_retry_after_only_lengthens_and_has_a_limit(asked: int, seconds: float) -> None:
    assert retry_policy(random=lambda: 0.5).delay(1, asked) == timedelta(seconds=seconds)


def test_retry_after_gives_no_extra_attempt() -> None:
    assert retry_policy(max_attempts=3).delay(3, 60) is None
    assert retry_policy(max_attempts=1).delay(1) is None


def test_largest_allowed_settings_do_not_overflow() -> None:
    largest: Callable[[], float] = lambda: ALMOST_ONE  # noqa: E731
    policy = RetryPolicy(
        max_attempts=100,
        base_seconds=3600,
        factor=10,
        max_seconds=604_800,
        jitter=1,
        retry_after_limit_seconds=1_209_600,
        random=largest,
    )
    assert policy.delay(99) == pytest.approx(timedelta(days=14), abs=timedelta(milliseconds=1))
