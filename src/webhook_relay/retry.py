"""When a failed attempt is repeated. See PLAN.md section 7.9."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta

# A number from 0 up to, but not including, 1.
type Randomness = Callable[[], float]


@dataclass(frozen=True)
class RetryPolicy:
    """Failed and crashed attempts both use this, so that there is only one kind of backoff."""

    max_attempts: int
    base_seconds: float
    factor: float
    max_seconds: float
    jitter: float
    retry_after_limit_seconds: float
    random: Randomness

    def delay(self, attempt_in_budget: int, retry_after_seconds: int = 0) -> timedelta | None:
        """The wait after this attempt of the budget, or None if it was the last one.

        A receiver can only make the wait longer, and only up to the limit.
        """
        if attempt_in_budget >= self.max_attempts:
            return None
        plain = min(self.max_seconds, self.base_seconds * self.factor ** (attempt_in_budget - 1))
        own = plain * (1 + self.jitter * self.random())
        # The limit comes first, because the number may be too large to become a float.
        return timedelta(seconds=max(own, min(retry_after_seconds, self.retry_after_limit_seconds)))
