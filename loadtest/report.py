"""Builds the tables of PLAN.md from the saved runs, so that no number is copied by hand.

Each table stands between two markers in PLAN.md. Percentiles come from the saved distributions,
which come from rows in Postgres. A cell without all of its runs stays empty.
"""

import math
import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from loadtest.scenarios import CONTROLS, SCENARIOS, Scenario
from loadtest.statistics import (
    Distribution,
    Spread,
    claiming_is_a_bottleneck,
    spread,
)
from loadtest.storage import Interrupted

type Run = dict[str, Any]  # JSON
type Value = Callable[[Run], float | None]

EMPTY = ""
# For values that make no sense in a scenario, which is not the same as not measured.
NOT_APPLICABLE = "-"
TITLES = {scenario.name: scenario for scenario in (*CONTROLS, *SCENARIOS)}


class Report:
    def __init__(self, runs: Mapping[str, Run], interrupted: Sequence[Interrupted]) -> None:
        self._runs = runs
        self._interrupted = interrupted

    def tables(self) -> dict[str, str]:
        return {
            "environment": self._environment(),
            "baseline": self._baseline(),
            "delay": self._delay(),
            "recovery": self._recovery(),
            "claiming": self._claiming(),
            "fast-endpoint": self._fast_endpoint(),
            "metrics-cost": self._metrics_cost(),
            "ramp": self._ramp(),
            "controls": self._controls(),
            "machine": self._machine(),
            "remarks": self._remarks(),
        }

    def _of(self, name: str) -> list[Run]:
        """All runs of a scenario, or none as long as one is missing."""
        keys = [TITLES[name].key(number + 1) for number in range(TITLES[name].repeats)]
        found = [self._runs[key] for key in keys if key in self._runs]
        return found if len(found) == len(keys) else []

    def _cell(self, name: str, value: Value, show: Callable[[float], str]) -> str:
        return show_spread(spread([value(run) for run in self._of(name)]), show)

    def _environment(self) -> str:
        found = next(
            (
                run
                for run in self._runs.values()
                if run["environment"].get("versions", {}).get("postgres")
            ),
            None,
        )
        if found is None:
            return "Not measured yet."
        who, where = found["identity"], found["environment"]
        versions = where["versions"]
        days = sorted({run["started_at"][:10] for run in self._runs.values()})
        commits = sorted({run["environment"]["commit"] for run in self._runs.values()})
        trees = ", ".join(f"`{name}` {who['git'][name][:12]}" for name in sorted(who["git"]))
        return "\n".join(
            (
                f"- **Measured:** {' to '.join(dict.fromkeys((days[0], days[-1])))}",
                f"- **Machine:** {who['cores']} cores of an {who['cpu_model']},"
                f" {where['memory_gib']} GiB memory, Linux {where['kernel']}",
                f"- **Versions:** Postgres {versions['postgres']}, Python {versions['python']},"
                f" Locust {versions['locust']}",
                f"- **Commit:** {', '.join(commit[:12] for commit in commits)}",
                f"- **Git hashes** of what ran: {trees}",
            )
        )

    def _baseline(self) -> str:
        rows = []
        for name in ("a-low", "a-middle", "a-high", "b", "c", "d", "e", "f"):
            scenario = TITLES[name]
            steady = scenario.kind == "steady"

            def api(share: float, name: str = name, steady: bool = steady) -> str:
                if not steady:
                    return NOT_APPLICABLE
                return self._cell(name, lambda run: response(run, share), milliseconds)

            accepted = (
                self._cell(name, lambda run: run["api"]["accepted_per_second"], one_digit)
                if steady
                else NOT_APPLICABLE
            )
            rows.append(
                [
                    label(scenario),
                    f"{scenario.endpoint_limit} / {scenario.customer_limit}",
                    accepted,
                    *(api(share) for share in (0.5, 0.95, 0.99)),
                    self._cell(name, lambda run: run["deliveries_per_second"], one_digit),
                    self._cell(name, lambda run: run["correctness"]["lost"], whole),
                    self._cell(name, lambda run: run["correctness"]["duplicates"], whole),
                ]
            )
        return table(
            "Scenario",
            "Limits",
            "Accepted/s",
            "API p50",
            "API p95",
            "API p99",
            "Deliveries/s",
            "Lost",
            "Duplicates",
            rows=rows,
        )

    def _delay(self) -> str:
        rows = []
        for name, group in (
            ("a-low", "all"),
            ("a-middle", "all"),
            ("a-high", "all"),
            ("c", "same customers"),
            ("c", "other customers"),
            ("d", "before the kill"),
            ("d", "after the kill"),
        ):

            def cell(part: str, share: float, name: str = name, group: str = group) -> str:
                return self._cell(
                    name, lambda run: durations(run, group, part).percentile(share), milliseconds
                )

            def waiting(run: Run, group: str = group) -> float | None:
                return waiting_share(run, group)

            def unfinished(run: Run, group: str = group) -> float:
                return durations(run, group, "accepted_to_succeeded").unfinished

            late = self._cell(name, lambda run: run["late"], whole)
            rows.append(
                [
                    label(TITLES[name]),
                    group,
                    cell("due_to_claimed", 0.5),
                    cell("due_to_claimed", 0.95),
                    cell("claimed_to_recorded", 0.5),
                    cell("claimed_to_recorded", 0.95),
                    *(cell("accepted_to_succeeded", share) for share in (0.5, 0.95, 0.99)),
                    self._cell(name, waiting, percent),
                    late,
                    self._cell(name, unfinished, whole),
                ]
            )
        return table(
            "Scenario",
            "Healthy deliveries",
            "Due to claimed p50",
            "p95",
            "Claimed to recorded p50",
            "p95",
            "Accepted to succeeded p50",
            "p95",
            "p99",
            "Waiting share",
            "Late, whole run",
            "Never finished",
            rows=rows,
        )

    def _recovery(self) -> str:
        """One row for each run, because a median would hide runs without a held delivery."""
        rows = []
        for number in range(1, TITLES["d"].repeats + 1):
            run = self._runs.get(TITLES["d"].key(number))
            if run is None:
                rows.append([str(number), EMPTY, EMPTY, EMPTY, EMPTY])
                continue
            found = run["recovery"]
            if not found["held"]:
                seconds = "none, the worker held no delivery"
            elif found["seconds"] is None:
                seconds = "not recovered in time"
            else:
                seconds = f"{found['seconds']:.1f} s"
            correct = run["correctness"]
            rows.append(
                [
                    *(str(number), str(found["held"]), seconds),
                    *(str(correct["lost"]), str(correct["duplicates"])),
                ]
            )
        return table(
            "Run",
            "Held by the killed worker",
            "From the kill until the last of them arrived",
            "Lost",
            "Duplicates",
            rows=rows,
        )

    def _claiming(self) -> str:
        rows = []
        for name in ("e", "f"):
            rows.append(
                [
                    label(TITLES[name]),
                    self._cell(name, lambda run: run["deliveries_per_second"], one_digit),
                    self._cell(name, lambda run: claims(run, "raced"), whole),
                    self._cell(name, lambda run: claims(run, "nothing"), whole),
                    self._cell(name, mean_claim, milliseconds_exact),
                    self._cell(name, lambda run: run["claim_time_share"], percent)
                    if name == "e"
                    else NOT_APPLICABLE,
                    self._cell(name, lambda run: run["resources"]["machine_busy"], percent),
                ]
            )
        shown = table(
            "Scenario",
            "Deliveries/s",
            "Raced claims",
            "Claims that found nothing",
            "Mean claim",
            "Lock share, at most",
            "Machine busy",
            rows=rows,
        )
        return f"{shown}\n\n{self._verdict()}"

    def _verdict(self) -> str:
        one, many = self._of("e"), self._of("f")
        answer = claiming_is_a_bottleneck(
            [run["deliveries_per_second"] for run in one],
            [run["deliveries_per_second"] for run in many],
            [claims(run, "raced") + claims(run, "nothing") for run in one],
            [claims(run, "raced") + claims(run, "nothing") for run in many],
        )
        if answer is None:
            return "**Is claiming per customer a bottleneck?** Not measured yet."
        if answer:
            return "**Is claiming per customer a bottleneck?** Yes, on this machine, by this rule."
        return (
            "**Is claiming per customer a bottleneck?** Not on this machine, by this rule. That"
            " does not show that it never is: see the lock share and how busy the machine was."
        )

    def _fast_endpoint(self) -> str:
        rows = [
            [
                title,
                self._cell(name, lambda run: run["deliveries_per_second_whole"], one_digit),
                self._cell(name, lambda run: run["seconds_until_done"], one_digit),
            ]
            for name, title in (("g-http", "HTTP"), ("g-https", "HTTPS"))
        ]
        return table("Receiver", "Deliveries/s", "Seconds for 2,000", rows=rows)

    def _metrics_cost(self) -> str:
        def delivered(run: Run) -> float | None:
            value: float | None = run["deliveries_per_second"]
            return value

        def accepted(run: Run) -> float | None:
            value: float | None = run["api"]["accepted_per_second"]
            return value

        rows = []
        for title, value, without, *others in (
            ("Deliveries/s, as in B", delivered, "b-main", "b", "b-monitoring"),
            ("Accepted events/s, as many as possible", accepted, "accept-main", "accept"),
        ):
            before = spread([value(run) for run in self._of(without)])
            row = [title, show_spread(before, one_digit)]
            for name in others:
                after = spread([value(run) for run in self._of(name)])
                row += [show_spread(after, one_digit), change(before, after)]
            rows.append(row + [NOT_APPLICABLE] * (6 - len(row)))
        updates = self._cell(
            "updates", lambda run: run["microseconds_per_delivery"], lambda value: f"{value:.0f} µs"
        )
        scrape = self._cell(
            "updates", lambda run: run["milliseconds_per_scrape"], milliseconds_exact
        )
        shown = table(
            "Measured",
            "Main, without metrics",
            "With metrics and exporter",
            "Change",
            "Also Prometheus and Grafana",
            "Change",
            rows=rows,
        )
        single = table(
            "One update of all metrics of a delivery",
            "One scrape of a worker",
            rows=[[updates, scrape]],
        )
        return f"{shown}\n\n{single}"

    def _ramp(self) -> str:
        names = (
            *("Events/s", "Accepted/s", "API p95", "Most due at once"),
            *("Oldest due at the end", "Machine busy", "Falls behind"),
        )
        run = self._runs.get("ramp-1")
        if run is None:
            return table(*names, rows=[[EMPTY] * len(names)])
        rows = [
            [
                str(step["rate"]),
                one_digit(step["api"]["accepted_per_second"]),
                milliseconds(response(step, 0.95) or 0),
                str(step["most_due"]),
                f"{step['oldest_age_at_the_end']:.1f} s",
                percent(step["resources"]["machine_busy"]),
                "yes" if step["falls_behind"] else "no",
            ]
            for step in run["steps"]
        ]
        return table(*names, rows=rows)

    def _controls(self) -> str:
        rows = []
        runs = self._of("locust")
        for index, step in enumerate(runs[0]["steps"] if runs else []):

            def of_step(value: Value, show: Callable[[float], str], at: int = index) -> str:
                return show_spread(spread([value(run["steps"][at]) for run in runs]), show)

            rows.append(
                [
                    f"Locust, {step['rate']} events/s planned",
                    of_step(lambda item: item["api"]["accepted_per_second"], one_digit),
                    of_step(lambda item: item["api"]["longest_delay_ms"], milliseconds),
                    of_step(lambda item: item["api"]["not_sent"], whole),
                    of_step(lambda item: cores(item, "locust"), two_digits),
                    of_step(lambda item: cores(item, "stub"), two_digits),
                ]
            )
        rows.append(
            [
                "Receiver, as fast as the client can",
                self._cell("receiver", lambda run: run["requests_per_second"], one_digit),
                *(NOT_APPLICABLE, NOT_APPLICABLE),
                self._cell("receiver", lambda run: cores(run, "receiver"), two_digits),
                self._cell("receiver", lambda run: cores(run, "tls-client"), two_digits),
            ]
        )
        return table(
            "Alone",
            "Requests/s",
            "Longest delay of a request",
            "Not sent",
            "CPU cores used",
            "CPU cores of its counterpart",
            rows=rows,
        )

    def _machine(self) -> str:
        rows = []
        for name in ("a-low", "a-middle", "a-high", "b", "c", "d", "e", "f"):

            def used(service: str, name: str = name) -> str:
                return self._cell(name, lambda run: cores(run, service), two_digits)

            steady = TITLES[name].kind == "steady"
            rows.append(
                [
                    label(TITLES[name]),
                    *(used(service) for service in ("postgres", "worker", "api", "receiver")),
                    used("locust") if steady else NOT_APPLICABLE,
                    self._cell(name, everything_else, two_digits),
                    self._cell(name, lambda run: run["resources"]["machine_busy"], percent),
                    self._cell(name, lambda run: run["resources"]["stolen"], percent),
                    self._cell(name, unused_slots, whole),
                    self._cell(name, lambda run: run["queue"]["most_connections"], whole),
                    self._cell(name, lambda run: memory(run, "worker"), whole),
                    self._cell(name, lambda run: memory(run, "postgres"), whole),
                ]
            )
        return table(
            "Scenario",
            "Postgres",
            "Workers",
            "API",
            "Receiver",
            "Locust",
            "Everything else",
            "Machine busy",
            "Stolen",
            "Unused send slots",
            "Connections",
            "Workers MiB",
            "Postgres MiB",
            rows=rows,
        )

    def _remarks(self) -> str:
        if not self._runs:
            return "Nothing measured yet."
        marked: dict[tuple[str, str], list[str]] = {}
        for key, run in sorted(self._runs.items()):
            name, _, number = key.rpartition("-")
            for mark in run["marks"]:
                marked.setdefault((name, mark), []).append(number)
        lines = [
            f"- {name}, {'run' if len(numbers) == 1 else 'runs'} {', '.join(numbers)}: {mark}"
            for (name, mark), numbers in marked.items()
        ]
        for item in self._interrupted:
            times = "once" if item.times == 1 else f"{item.times} times"
            lines.append(f"- {item.key}: interrupted {times}, without a result")
        unclear = sum(
            (run.get("correctness") or {}).get("unanswered_requests", 0)
            for run in self._runs.values()
        )
        lines.append(f"- Requests without a clear answer, all runs together: {unclear}")
        return "\n".join(lines)


# Values of one run


def durations(run: Run, group: str, part: str) -> Distribution:
    return Distribution.from_json(run["durations"][group][part])


def response(run: Run, share: float) -> float | None:
    return Distribution.from_json(run["api"]["response"]).percentile(share)


def waiting_share(run: Run, group: str) -> float | None:
    """How much of all delivery time together was the wait until the claim."""
    waited, arrived = (
        durations(run, group, part) for part in ("due_to_claimed", "accepted_to_succeeded")
    )
    if waited.unfinished or arrived.unfinished or not arrived.total:
        return None
    sums = [
        sum(value * count for value, count in item.counts.items()) for item in (waited, arrived)
    ]
    return sums[0] / sums[1] if sums[1] else None


def claims(run: Run, result: str) -> float:
    found: int = run["claiming"]["claims"][result]
    return found


def mean_claim(run: Run) -> float:
    """In milliseconds, over claims that held the lock of a customer."""
    seconds = sum(run["claiming"]["seconds"][name] for name in ("claimed", "raced"))
    return 1000 * seconds / max(1, claims(run, "claimed") + claims(run, "raced"))


def cores(run: Run, service: str) -> float | None:
    found: float | None = run["resources"]["cpu_cores"].get(service)
    return found


def everything_else(run: Run) -> float:
    """CPU time that belongs to no container: the kernel's network, Docker, and this Codespace."""
    found = run["resources"]
    used: float = found["machine_busy"] * run["identity"]["cores"] - sum(
        found["cpu_cores"].values()
    )
    return used


def memory(run: Run, service: str) -> float | None:
    found: float | None = run["resources"]["peak_memory_mib"].get(service)
    return found


def unused_slots(run: Run) -> float | None:
    busy = run["queue"]["mean_busy_slots"]
    slots = int(run["settings"]["worker"]["send_slots"]) * run["processes"]["worker"]
    return None if busy is None else slots - busy


# How values look


def label(scenario: Scenario) -> str:
    if scenario.kind == "steady":
        return f"{scenario.title} ({scenario.rate:g} events/s)"
    return scenario.title


def one_digit(value: float) -> str:
    return f"{value:,.1f}"


def two_digits(value: float) -> str:
    return f"{value:.2f}"


def whole(value: float) -> str:
    return f"{value:,.0f}"


def percent(value: float) -> str:
    return f"{value * 100:.0f}%"


def milliseconds(value: float) -> str:
    return "not finished" if math.isinf(value) else f"{value:,.0f} ms"


def milliseconds_exact(value: float) -> str:
    return f"{value:.1f} ms"


def show_spread(found: Spread | None, show: Callable[[float], str]) -> str:
    if found is None:
        return EMPTY
    middle, low, high = (show(item) for item in (found.median, found.lowest, found.highest))
    return middle if low == high else f"{middle} ({low} to {high})"


def change(without: Spread | None, with_metrics: Spread | None) -> str:
    """The change of the median. Ranges that overlap can hide or invent a small difference."""
    if without is None or with_metrics is None:
        return EMPTY
    share = with_metrics.median / without.median - 1
    overlap = with_metrics.highest >= without.lowest and without.highest >= with_metrics.lowest
    return f"{share * 100:+.1f}%" + (", ranges overlap" if overlap else "")


def table(*names: str, rows: Sequence[Sequence[str]]) -> str:
    lines = ["| " + " | ".join(names) + " |", "|" + "---|" * len(names)]
    for row in rows:
        if len(row) != len(names):
            raise ValueError(f"A row has {len(row)} cells instead of {len(names)}")
        lines.append("| " + " | ".join(row) + " |")
    return "\n".join(lines)


# PLAN.md


def insert_tables(document: str, tables: Mapping[str, str]) -> str:
    """Replace what stands between the markers. Every table must have its place."""
    for name, content in tables.items():
        pattern = rf"(<!-- loadtest:{name} -->\n).*?(<!-- /loadtest:{name} -->)"
        document, count = re.subn(
            pattern,
            lambda match, content=content: f"{match[1]}{content}\n{match[2]}",  # type: ignore[misc]
            document,
            flags=re.DOTALL,
        )
        if count != 1:
            raise ValueError(f"PLAN.md has {count} places for the table {name}")
    return document
