"""The load test. See PLAN.md section 11.

uv run python -m loadtest run       the full test. The same command continues it.
uv run python -m loadtest trial     short runs, kept away from the results
uv run python -m loadtest status    what is done and what is left
uv run python -m loadtest report    writes the tables in docs/PLAN.md
"""

import argparse
import asyncio
import hashlib
import json
import sys
import time
from collections.abc import Sequence
from pathlib import Path

from loadtest.environment import identity, uncommitted_changes
from loadtest.report import Report, insert_tables
from loadtest.runner import run_scenario
from loadtest.scenarios import Scenario, all_runs, shortened
from loadtest.stack import ROOT, RunFailedError, build_images
from loadtest.storage import RefusedError, RunStore

RESULTS = ROOT / "docs" / "results" / "step-6"
TRIALS = ROOT / ".loadtest-trial"
PLAN = ROOT / "docs" / "PLAN.md"


def require_committed_code() -> None:
    if changes := uncommitted_changes():
        raise RefusedError(
            "Commit these first, so that the results can name their code: " + ", ".join(changes)
        )


def measure(store: RunStore, runs: Sequence[tuple[Scenario, int]], *, trial: bool) -> None:
    """Run everything that has no result yet. Each result is on disk before the next run starts."""
    if not trial:
        require_committed_code()
    same = identity(trial=trial)
    store.check_same(same)
    missing = [(item, number) for item, number in runs if not store.is_done(item.key(number))]
    print(f"{len(runs) - len(missing)} of {len(runs)} runs are done. Results: {store.folder}")
    if not missing:
        return
    print("Building the images")
    asyncio.run(build_images({"branch", *(item.image for item, _ in missing)}))
    for position, (scenario, number) in enumerate(missing, 1):
        key = scenario.key(number)
        # The code can change while this runs. Then the next result would be of other code.
        store.check_same(identity(trial=trial))
        if not trial:
            require_committed_code()
        print(f"{time.strftime('%H:%M:%S')} {position} of {len(missing)}: {key}", flush=True)
        store.note_start(key)
        result = asyncio.run(run_scenario(scenario))
        store.save(key, {"key": key, "identity": same, **result})
        marks = f" ({', '.join(result['marks'])})" if result["marks"] else ""
        print(f"         saved after {result['seconds_total']:.0f} s{marks}", flush=True)


def chosen(names: str | None, *, trial: bool, whole_length: bool) -> list[tuple[Scenario, int]]:
    runs = list(all_runs())
    if trial:
        runs = [(item, number) for item, number in runs if number == 1]
        if not whole_length:
            runs = [(shortened(item), number) for item, number in runs]
    if names is None:
        return runs
    wanted = set(names.split(","))
    unknown = wanted - {item.name for item, _ in runs}
    if unknown:
        raise RefusedError(f"Unknown: {', '.join(sorted(unknown))}")
    return [(item, number) for item, number in runs if item.name in wanted]


def trial_store(*, whole_length: bool) -> RunStore:
    """A folder for each state of the code, because trials run while the code still changes."""
    state = json.dumps([identity(trial=True), whole_length], sort_keys=True)
    return RunStore(TRIALS / hashlib.sha256(state.encode()).hexdigest()[:10])


def write_report(store: RunStore, *, check: bool) -> bool:
    """Returns whether PLAN.md was already right."""
    before = PLAN.read_text()
    after = insert_tables(before, Report(store.load(), store.interrupted()).tables())
    if before != after and not check:
        PLAN.write_text(after)
    return before == after


def show_status(store: RunStore) -> None:
    runs = list(all_runs())
    done = store.load()
    missing = [item.key(number) for item, number in runs if item.key(number) not in done]
    print(f"{len(runs) - len(missing)} of {len(runs)} runs are done")
    if done:
        minutes = sum(run["seconds_total"] for run in done.values()) / 60
        print(f"They took {minutes:.0f} minutes without building the images")
    if missing:
        print("Missing:", ", ".join(missing))
    for item in store.interrupted():
        print(f"Interrupted: {item.key}, {item.times} times")


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="python -m loadtest",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=__doc__,
    )
    parser.add_argument("command", choices=("run", "trial", "status", "report"))
    parser.add_argument("--only", metavar="NAMES", help="trial: these scenarios, as in a-low,b")
    parser.add_argument("--whole-length", action="store_true", help="trial: not shortened")
    parser.add_argument("--check", action="store_true", help="report: only compare")
    parser.add_argument("--folder", type=Path, help="report: of these runs, and only print it")
    arguments = parser.parse_args()
    try:
        if arguments.command == "trial":
            whole = arguments.whole_length
            store = trial_store(whole_length=whole)
            measure(store, chosen(arguments.only, trial=True, whole_length=whole), trial=True)
        elif arguments.command == "run":
            measure(RunStore(RESULTS), chosen(None, trial=False, whole_length=True), trial=False)
        elif arguments.command == "status":
            show_status(RunStore(RESULTS))
        elif arguments.folder is not None:
            other = RunStore(arguments.folder)
            for name, content in Report(other.load(), other.interrupted()).tables().items():
                print(f"## {name}\n\n{content}\n")
        elif not write_report(RunStore(RESULTS), check=arguments.check) and arguments.check:
            print("The tables in docs/PLAN.md differ from the results. Run: loadtest report")
            return 1
    except (RefusedError, RunFailedError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
