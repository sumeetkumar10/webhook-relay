"""What the load test runs. See PLAN.md section 11.

The levels and sizes were chosen from trial runs and are part of the reviewed code. They do not
change between the runs of one load test.
"""

from collections.abc import Iterator
from dataclasses import dataclass, replace
from typing import Literal

ROUNDS = 5
WARM_UP_SECONDS = 15.0
PAYLOAD_BYTES = 1024
# A healthy delivery that is not done this long after the last event counts as late.
LATE_SECONDS = 10.0
RAMP_RATES = (5, 10, 20, 30, 40, 50, 60)
# Events per second. Every event goes to two healthy endpoints.
LOW, MIDDLE, HIGH = 10, 20, 30
# The state of main before this step, to measure what the metrics cost.
BASELINE_COMMIT = "0d30c87"

type Kind = Literal["steady", "backlog", "accept", "ramp", "locust", "receiver", "updates"]


@dataclass(frozen=True)
class Scenario:
    name: str
    title: str
    kind: Kind
    customers: int = 4
    endpoints: int = 2
    workers: int = 2
    endpoint_limit: int = 5
    customer_limit: int = 20
    answer_ms: int = 20
    https: bool = True
    # Events per second, and for how long they are measured.
    rate: float = 0
    seconds: float = 60
    warm_up: float = WARM_UP_SECONDS
    # Deliveries that wait before the workers start, over all endpoints together.
    backlog: int = 0
    # Customer 1 gets a slow endpoint, customer 2 a dead one.
    with_slow_and_dead: bool = False
    # Seconds of the measurement until one worker gets SIGKILL.
    kill_after: float | None = None
    # How long to wait for healthy deliveries after the last event, or after the start.
    patience: float = 60
    image: Literal["branch", "main"] = "branch"
    monitoring: bool = False
    repeats: int = ROUNDS

    def key(self, number: int) -> str:
        return f"{self.name}-{number}"


_backlog = Scenario("b", "B", "backlog", endpoints=5, backlog=8000, patience=300)
_accept = Scenario("accept", "M, accept", "accept", workers=0, seconds=30, warm_up=5)
_fast = Scenario(
    *("g-http", "G, HTTP", "backlog"),
    customers=1,
    endpoints=1,
    workers=1,
    answer_ms=5,
    backlog=2000,
    patience=120,
    https=False,
)
_middle = Scenario("a-middle", "A, middle", "steady", rate=MIDDLE)

CONTROLS = (
    Scenario("locust", "K, Locust", "locust", seconds=12, repeats=3),
    Scenario("receiver", "K, receiver", "receiver", seconds=12, repeats=3),
    Scenario("updates", "M, one update", "updates", repeats=3),
    Scenario("ramp", "Ramp", "ramp", seconds=30, warm_up=0, repeats=1),
)
SCENARIOS = (
    replace(_middle, name="a-low", title="A, low", rate=LOW),
    _middle,
    replace(_middle, name="a-high", title="A, high", rate=HIGH),
    _backlog,
    replace(_middle, name="c", title="C", with_slow_and_dead=True),
    replace(_middle, name="d", title="D", answer_ms=500, seconds=90, kill_after=15, patience=90),
    replace(_backlog, name="e", title="E", customers=1, endpoints=20, customer_limit=100),
    replace(_backlog, name="f", title="F", customers=20, endpoints=1, customer_limit=100),
    _fast,
    replace(_fast, name="g-https", title="G, HTTPS", https=True),
    replace(_backlog, name="b-main", title="M, main", image="main"),
    replace(_backlog, name="b-monitoring", title="M, monitoring", monitoring=True),
    _accept,
    replace(_accept, name="accept-main", title="M, accept, main", image="main"),
)


def all_runs() -> Iterator[tuple[Scenario, int]]:
    """Controls first. Then rounds with every scenario once, each starting at another one.

    So a slow phase of the machine does not hit only one scenario, and an early stop leaves
    complete rounds.
    """
    for scenario in CONTROLS:
        for number in range(1, scenario.repeats + 1):
            yield scenario, number
    for number in range(1, ROUNDS + 1):
        first = (number - 1) * 3 % len(SCENARIOS)
        for scenario in (*SCENARIOS[first:], *SCENARIOS[:first]):
            yield scenario, number


def shortened(scenario: Scenario) -> Scenario:
    """For trial runs. Long enough to see every part work, too short for results."""
    return replace(
        scenario,
        seconds=min(scenario.seconds, 20 if scenario.kind != "ramp" else 12),
        warm_up=min(scenario.warm_up, 5),
        backlog=min(scenario.backlog, 1000),
        kill_after=None if scenario.kill_after is None else 10,
    )
