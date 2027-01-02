"""Nothing that was measured may get lost, and nothing may be mixed."""

import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

from loadtest.__main__ import chosen, measure
from loadtest.environment import uncommitted_changes
from loadtest.scenarios import CONTROLS, ROUNDS, SCENARIOS, Scenario, all_runs, shortened
from loadtest.storage import Interrupted, RefusedError, RunStore

IDENTITY = {"git": {"src": "abc"}, "cpu_model": "Fast CPU", "cores": 2, "trial": False}


@pytest.fixture
def store(tmp_path: Path) -> RunStore:
    return RunStore(tmp_path / "results")


def finished(store: RunStore, key: str) -> None:
    store.note_start(key)
    store.save(key, {"key": key, "identity": IDENTITY})


def test_save_and_load(store: RunStore) -> None:
    assert store.load() == {}
    finished(store, "a-1")
    assert store.is_done("a-1")
    assert list(store.load()) == ["a-1"]
    assert store.interrupted() == []


def test_a_stop_while_saving_leaves_no_result(
    store: RunStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    def stop(*_: object) -> None:
        raise KeyboardInterrupt

    store.note_start("a-1")
    with monkeypatch.context() as patch:
        patch.setattr(Path, "rename", stop)
        with pytest.raises(KeyboardInterrupt):
            store.save("a-1", {"identity": IDENTITY})
    assert not store.is_done("a-1")
    assert store.load() == {}
    assert store.interrupted() == [Interrupted("a-1", 1)]
    finished(store, "a-1")
    assert store.is_done("a-1")
    assert store.interrupted() == [Interrupted("a-1", 1)]


def test_a_result_is_on_disk_before_it_gets_its_name(
    store: RunStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    steps: list[str] = []
    fsync, rename = os.fsync, Path.rename

    def note_fsync(descriptor: int) -> None:
        steps.append("fsync")
        fsync(descriptor)

    def note_rename(self: Path, target: Path) -> Path:
        steps.append("rename")
        return rename(self, target)

    store.note_start("a-1")
    monkeypatch.setattr(os, "fsync", note_fsync)
    monkeypatch.setattr(Path, "rename", note_rename)
    store.save("a-1", {"identity": IDENTITY})
    assert steps == ["fsync", "rename", "fsync"]


def test_a_finished_run_is_never_replaced(store: RunStore) -> None:
    finished(store, "a-1")
    before = store.path("a-1").read_bytes()
    with pytest.raises(RefusedError, match="never replaced"):
        store.save("a-1", {"identity": IDENTITY, "better": True})
    assert store.path("a-1").read_bytes() == before


def test_a_cut_off_line_of_the_starts(store: RunStore) -> None:
    store.note_start("a-1")
    with (store.folder / "starts.jsonl").open("a") as file:
        file.write('{"key": "a-')
    assert store.interrupted() == [Interrupted("a-1", 1)]


@pytest.mark.parametrize(
    "change",
    [
        {"cpu_model": "Other CPU"},
        {"cores": 4},
        {"git": {"src": "changed"}},
        {"trial": True},
        {"uncommitted": "123"},
    ],
)
def test_refuses_to_mix(store: RunStore, change: dict[str, object]) -> None:
    finished(store, "a-1")
    store.check_same(IDENTITY)
    with pytest.raises(RefusedError, match=next(iter(change))) as refused:
        store.check_same({**IDENTITY, **change})
    assert "still there" in str(refused.value)
    assert store.is_done("a-1")


@pytest.fixture
def no_containers(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The names of the scenarios that would have run."""
    ran: list[str] = []

    async def run(scenario: Scenario) -> dict[str, Any]:
        ran.append(scenario.name)
        if scenario.name == "stops" and ran.count("stops") == 1:
            raise KeyboardInterrupt
        return {"marks": [], "seconds_total": 1.0}

    async def build(_: set[str]) -> None:
        pass

    monkeypatch.setattr("loadtest.__main__.run_scenario", run)
    monkeypatch.setattr("loadtest.__main__.build_images", build)
    monkeypatch.setattr("loadtest.__main__.identity", lambda *, trial: IDENTITY | {"trial": trial})
    monkeypatch.setattr("loadtest.__main__.uncommitted_changes", lambda: [])
    return ran


def test_continues_where_it_stopped(store: RunStore, no_containers: list[str]) -> None:
    runs = [(Scenario(name, name, "steady"), 1) for name in ("first", "stops", "last")]
    with pytest.raises(KeyboardInterrupt):
        measure(store, runs, trial=False)
    assert list(store.load()) == ["first-1"]
    measure(store, runs, trial=False)
    assert no_containers == ["first", "stops", "stops", "last"]
    assert store.interrupted() == [Interrupted("stops-1", 1)]
    measure(store, runs, trial=False)
    assert len(no_containers) == 4


def test_stops_on_another_cpu(
    store: RunStore, no_containers: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = [(Scenario(name, name, "steady"), 1) for name in ("first", "last")]
    measure(store, runs[:1], trial=False)
    saved = store.path("first-1").read_bytes()
    monkeypatch.setattr(
        "loadtest.__main__.identity",
        lambda *, trial: {**IDENTITY, "trial": trial, "cpu_model": "Other CPU"},
    )
    with pytest.raises(RefusedError, match="cpu_model"):
        measure(store, runs, trial=False)
    assert no_containers == ["first"]
    assert store.path("first-1").read_bytes() == saved


def test_code_that_changes_during_the_test_stops_it(
    store: RunStore, no_containers: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = [(Scenario(name, name, "steady"), 1) for name in ("first", "last")]
    monkeypatch.setattr(
        "loadtest.__main__.uncommitted_changes", lambda: ["compose.yaml"] if no_containers else []
    )
    with pytest.raises(RefusedError, match=r"compose\.yaml"):
        measure(store, runs, trial=False)
    assert no_containers == ["first"]


def test_results_are_not_uncommitted_code(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    def git(*arguments: str) -> None:
        command = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *arguments]
        subprocess.run(command, cwd=tmp_path, check=True, capture_output=True)

    monkeypatch.setattr("loadtest.environment.ROOT", tmp_path)
    for name in ("src/a.py", "docs/PLAN.md"):
        (tmp_path / name).parent.mkdir()
        (tmp_path / name).write_text("1")
    git("init", "-q")
    git("add", ".")
    git("commit", "-qm", "first")
    assert uncommitted_changes() == []
    (tmp_path / "docs" / "results").mkdir()
    (tmp_path / "docs" / "results" / "a-1.json").write_text("{}")
    (tmp_path / "docs" / "PLAN.md").write_text("2")
    assert uncommitted_changes() == []
    (tmp_path / "src" / "a.py").write_text("2")
    (tmp_path / "new.py").write_text("1")
    assert uncommitted_changes() == ["src/a.py", "new.py"]


# What runs


def test_every_run_is_there_once() -> None:
    keys = [scenario.key(number) for scenario, number in all_runs()]
    assert len(keys) == len(set(keys))
    assert len(keys) == ROUNDS * len(SCENARIOS) + sum(item.repeats for item in CONTROLS)


def test_rounds_start_differently_and_controls_come_first() -> None:
    runs = list(all_runs())
    first = sum(item.repeats for item in CONTROLS)
    assert [item for item, _ in runs[:first]] == [
        item for item in CONTROLS for _ in range(item.repeats)
    ]
    starts = [runs[first + number * len(SCENARIOS)] for number in range(ROUNDS)]
    assert [number for _, number in starts] == list(range(1, ROUNDS + 1))
    assert len({item.name for item, _ in starts}) == ROUNDS


def by_name(name: str) -> Scenario:
    return next(item for item in (*CONTROLS, *SCENARIOS) if item.name == name)


def test_e_and_f_differ_only_in_their_customers() -> None:
    e, f = by_name("e"), by_name("f")
    assert (e.customers, e.endpoints, f.customers, f.endpoints) == (1, 20, 20, 1)
    changed = {name for name in vars(e) if getattr(e, name) != getattr(f, name)}
    assert changed == {"name", "title", "customers", "endpoints"}
    assert (e.endpoint_limit, e.customer_limit, e.workers) == (5, 100, 2)


def test_scenarios_as_agreed() -> None:
    fast = by_name("g-http")
    assert (fast.backlog, fast.answer_ms, fast.endpoint_limit, fast.workers) == (2000, 5, 5, 1)
    assert (by_name("d").answer_ms, by_name("d").kill_after) == (500, 15)
    for name in ("a-low", "a-middle", "a-high", "b", "c", "d", "g-http", "g-https"):
        assert (by_name(name).endpoint_limit, by_name(name).customer_limit) == (5, 20)


def test_trials_are_shorter() -> None:
    for scenario, number in chosen(None, trial=True, whole_length=False):
        assert number == 1
        assert scenario == shortened(scenario)
    with pytest.raises(RefusedError, match="Unknown: z"):
        chosen("b,z", trial=True, whole_length=False)
