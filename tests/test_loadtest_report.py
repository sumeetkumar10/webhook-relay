"""The tables of PLAN.md: known files give known tables, and nothing is ever invented."""

import json
from itertools import pairwise
from pathlib import Path
from typing import Any

import pytest
from conftest import PROJECT_ROOT

from loadtest.__main__ import PLAN, RESULTS, write_report
from loadtest.report import Report, change, insert_tables, table, waiting_share
from loadtest.scenarios import CONTROLS, RAMP_RATES, SCENARIOS, Scenario, all_runs
from loadtest.statistics import Spread, distribution
from loadtest.storage import RunStore

GIT = {name: name[0] * 40 for name in ("src", "migrations", "loadtest", "compose.yaml")}


def invented(scenario: Scenario, number: int) -> dict[str, Any]:
    """A run whose values are easy to recognise: the run number is part of most of them."""
    groups = ["all"]
    if scenario.name == "c":
        groups = ["same customers", "other customers"]
    if scenario.name == "d":
        groups = ["before the kill", "after the kill"]
    parts = {
        "due_to_claimed": distribution([0.3] * 10).as_json(),
        "claimed_to_recorded": distribution([0.1] * 10).as_json(),
        "accepted_to_succeeded": distribution([0.4 + number / 1000] * 10).as_json(),
    }
    api = {
        "accepted_per_second": scenario.rate or 100.0 + number,
        "response": distribution([number / 1000] * 100).as_json(),
        "longest_delay_ms": number,
        "not_sent": 0,
        "statuses": {"202": 10},
    }
    resources = {
        "cpu_cores": {
            **dict.fromkeys(("postgres", "worker", "api", "receiver"), 0.25),
            **dict.fromkeys(("locust", "stub", "tls-client"), 0.125),
        },
        "machine_busy": 0.75,
        "stolen": 0.0,
        "peak_memory_mib": {"worker": 200, "postgres": 300},
    }
    run: dict[str, Any] = {
        "identity": {"git": GIT, "cpu_model": "Test CPU", "cores": 2},
        "environment": {
            "commit": "c" * 40,
            "memory_gib": 8.0,
            "kernel": "6",
            "versions": {"postgres": "18", "python": "3.12", "locust": "2"},
        },
        "started_at": f"2027-01-0{number}T10:00:00+00:00",
        "marks": [],
        "api": api,
        "resources": resources,
        "queue": {"mean_busy_slots": 20.0, "most_connections": 12},
        "settings": {"worker": {"send_slots": "50"}},
        "processes": {"worker": scenario.workers},
        "correctness": {"lost": 0, "duplicates": number % 2, "unanswered_requests": 0},
        "claiming": {
            "claims": {"claimed": 90, "raced": 10, "nothing": 5, "error": 0},
            "seconds": {"claimed": 0.4, "raced": 0.1, "nothing": 0.1, "error": 0},
        },
        "claim_time_share": 0.5,
        "deliveries_per_second": 50.0 + number,
        "deliveries_per_second_whole": 80.0 + number,
        "seconds_until_done": 20.0,
        "late": 0,
        # A copy for each group, as in a file.
        "durations": {group: json.loads(json.dumps(parts)) for group in groups},
    }
    step = {"api": api, "resources": resources}
    extra: dict[str, dict[str, Any]] = {
        "d": {"recovery": {"held": number, "recovered": number, "seconds": 50.0 + number}},
        "locust": {"steps": [{"rate": 90, **step}]},
        "receiver": {"requests_per_second": 400.0},
        "updates": {"microseconds_per_delivery": 30.0, "milliseconds_per_scrape": 1.5},
        "ramp": {
            "steps": [
                {
                    "rate": rate,
                    "most_due": 7,
                    "oldest_age_at_the_end": 0.5,
                    "falls_behind": False,
                    **step,
                }
                for rate in RAMP_RATES
            ]
        },
    }
    return run | extra.get(scenario.name, {})


@pytest.fixture
def runs() -> dict[str, dict[str, Any]]:
    return {item.key(number): invented(item, number) for item, number in all_runs()}


def cells(line: str) -> list[str]:
    return [cell.strip() for cell in line.split("|")[1:-1]]


def row_of(shown: str, *start: str) -> list[str]:
    """The cells of the one row that starts with these."""
    rows = [cells(line) for line in shown.splitlines()]
    (found,) = [row for row in rows if row[: len(start)] == list(start)]
    return found


def test_known_files_give_known_tables(runs: dict[str, dict[str, Any]]) -> None:
    tables = Report(runs, []).tables()
    a = row_of(tables["baseline"], "A, middle (20 events/s)")
    response = "3 ms (1 ms to 5 ms)"
    assert a[1:6] == ["5 / 20", "20.0", response, response, response]
    assert a[6:] == ["53.0 (51.0 to 55.0)", "0", "1 (0 to 1)"]
    # A prepared backlog has no requests.
    assert row_of(tables["baseline"], "E")[1:6] == ["5 / 100", "-", "-", "-", "-"]
    c = row_of(tables["delay"], "C (20 events/s)", "same customers")
    assert c[2:6] == ["300 ms", "300 ms", "100 ms", "100 ms"]
    assert c[6] == "403 ms (401 ms to 405 ms)"
    assert c[9] == "74% (74% to 75%)"
    assert row_of(tables["recovery"], "3") == ["3", "3", "53.0 s", "0", "1"]
    assert row_of(tables["fast-endpoint"], "HTTPS") == ["HTTPS", "83.0 (81.0 to 85.0)", "20.0"]
    assert row_of(tables["claiming"], "E")[2:] == ["10", "5", "5.0 ms", "50%", "75%"]
    assert "Not on this machine" in tables["claiming"]
    # 2 cores at 75%, minus the seven containers.
    assert row_of(tables["machine"], "B")[1:7] == ["0.25", "0.25", "0.25", "0.25", "-", "0.12"]
    assert row_of(tables["machine"], "B")[9] == "80"
    assert "Test CPU" in tables["environment"]
    assert "2027-01-01 to 2027-01-05" in tables["environment"]


@pytest.mark.parametrize("name", [item.name for item in (*CONTROLS, *SCENARIOS)])
def test_one_missing_run_empties_its_cells(runs: dict[str, dict[str, Any]], name: str) -> None:
    """Four of five runs would look like a result. Nothing else may change."""
    complete = Report(runs, []).tables()
    scenario = next(item for item in (*CONTROLS, *SCENARIOS) if item.name == name)
    del runs[scenario.key(1)]
    partial = Report(runs, []).tables()
    assert partial != complete
    for key in partial.keys() - {"remarks", "environment"}:
        before = [cells(line) for line in complete[key].splitlines()]
        for row in (cells(line) for line in partial[key].splitlines() if line.startswith("|")):
            assert any(
                len(row) == len(old)
                and all(new in ("", was) for new, was in zip(row, old, strict=True))
                for old in before
            ), (key, row)


def test_no_runs_give_no_numbers() -> None:
    for name, shown in Report({}, []).tables().items():
        lines = shown.splitlines()
        headers = {above for above, line in pairwise(lines) if "---" in line}
        rows = [line for line in lines if line.startswith("|") and "---" not in line]
        for line in (row for row in rows if row not in headers):
            values = cells(line)[2 if name == "delay" else 1 :]
            assert set(values) <= {"5 / 20", "5 / 100", "-", ""}, (name, line)


def test_recovery_without_a_held_delivery_is_never_zero(runs: dict[str, dict[str, Any]]) -> None:
    runs["d-1"]["recovery"] = {"held": 0, "recovered": 0, "seconds": None}
    runs["d-2"]["recovery"] = {"held": 4, "recovered": 3, "seconds": None}
    shown = Report(runs, []).tables()["recovery"]
    assert row_of(shown, "1")[1:3] == ["0", "none, the worker held no delivery"]
    assert row_of(shown, "2")[1:3] == ["4", "not recovered in time"]


def test_deliveries_that_never_finished(runs: dict[str, dict[str, Any]]) -> None:
    for number in range(1, 6):
        found = runs[f"a-high-{number}"]["durations"]["all"]
        for part in ("claimed_to_recorded", "accepted_to_succeeded"):
            found[part]["unfinished"] = 2
    row = row_of(Report(runs, []).tables()["delay"], "A, high (30 events/s)")
    assert row[2] == "300 ms"
    assert row[6] == "403 ms (401 ms to 405 ms)"
    assert row[7:9] == ["not finished", "not finished"]
    # The share cannot be known, and leaving them out would be wrong.
    assert (row[9], row[11]) == ("", "2")


def test_remarks_show_what_went_wrong(runs: dict[str, dict[str, Any]], tmp_path: Path) -> None:
    runs["b-2"]["marks"] = ["machine busy"]
    runs["a-low-3"]["marks"] = runs["a-low-4"]["marks"] = ["machine busy"]
    runs["a-low-1"]["correctness"]["unanswered_requests"] = 3
    store = RunStore(tmp_path)
    for _ in range(2):
        store.note_start("c-1")
    shown = Report(runs, store.interrupted()).tables()["remarks"]
    assert shown.splitlines() == [
        "- a-low, runs 3, 4: machine busy",
        "- b, run 2: machine busy",
        "- c-1: interrupted 2 times, without a result",
        "- Requests without a clear answer, all runs together: 3",
    ]


def test_waiting_share() -> None:
    run = invented(next(item for item in SCENARIOS if item.name == "a-low"), 5)
    assert waiting_share(run, "all") == pytest.approx(300 / 405)


def test_change_says_when_ranges_overlap() -> None:
    assert change(Spread(100, 95, 105), Spread(97, 92, 99)) == "-3.0%, ranges overlap"
    assert change(Spread(100, 95, 105), Spread(80, 78, 82)) == "-20.0%"
    assert change(None, Spread(80, 78, 82)) == ""


def test_a_row_with_a_missing_cell_is_an_error() -> None:
    with pytest.raises(ValueError, match="1 cells instead of 2"):
        table("a", "b", rows=[["1"]])


def test_insert_tables() -> None:
    document = "x\n<!-- loadtest:a -->\nold 1\n<!-- /loadtest:a -->\ny 2\n"
    once = insert_tables(document, {"a": r"new \1"})
    assert once == "x\n<!-- loadtest:a -->\nnew \\1\n<!-- /loadtest:a -->\ny 2\n"
    assert insert_tables(once, {"a": r"new \1"}) == once
    with pytest.raises(ValueError, match="0 places for the table b"):
        insert_tables(document, {"b": ""})


def test_check_finds_a_changed_digit(
    runs: dict[str, dict[str, Any]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = tmp_path / "PLAN.md"
    plan.write_text(PLAN.read_text())
    monkeypatch.setattr("loadtest.__main__.PLAN", plan)
    store = RunStore(tmp_path / "results")
    store.folder.mkdir()
    for key, run in runs.items():
        store.path(key).write_text(json.dumps(run))
    assert not write_report(store, check=False)
    assert write_report(store, check=True)
    written = plan.read_text()
    assert "53.0 (51.0 to 55.0)" in written
    plan.write_text(written.replace("53.0 (51.0", "53.1 (51.0", 1))
    assert not write_report(store, check=True)
    # Checking alone must not repair it.
    assert "53.1 (51.0" in plan.read_text()


def test_plan_shows_exactly_the_saved_results() -> None:
    assert write_report(RunStore(RESULTS), check=True), "Run: python -m loadtest report"


def test_saved_results_are_small_and_hold_no_secrets() -> None:
    keys = {item.key(number) for item, number in all_runs()}
    for path in (PROJECT_ROOT / "docs" / "results").rglob("*.json"):
        assert path.stem in keys, path.name
        assert path.stat().st_size < 100_000, path.name
        found = path.read_text()
        for word in ("password", "encryption_key", "whsec_", "whr_", "secret"):
            assert word not in found.lower(), path.name
        assert json.loads(found)["identity"]["trial"] is False
