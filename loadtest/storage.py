"""Saves finished runs, and knows which ones are missing.

A file is complete or does not exist. Nothing here ever deletes or replaces a finished run.
"""

import json
import os
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

STARTS = "starts.jsonl"


class RefusedError(Exception):
    """Continuing would mix results that cannot be compared. The message is for the user."""


@dataclass(frozen=True)
class Interrupted:
    key: str
    times: int


class RunStore:
    def __init__(self, folder: Path) -> None:
        self.folder = folder

    def path(self, key: str) -> Path:
        return self.folder / f"{key}.json"

    def is_done(self, key: str) -> bool:
        return self.path(key).exists()

    # Any, because a run is JSON.
    def load(self) -> dict[str, dict[str, Any]]:
        """All finished runs by their key."""
        return {
            path.stem: json.loads(path.read_text()) for path in sorted(self.folder.glob("*.json"))
        }

    def note_start(self, key: str) -> None:
        """Written before anything else, so that an interrupted run cannot disappear."""
        self.folder.mkdir(parents=True, exist_ok=True)
        line = json.dumps({"key": key, "at": datetime.now(UTC).isoformat(timespec="seconds")})
        with (self.folder / STARTS).open("a") as file:
            file.write(line + "\n")
            file.flush()
            os.fsync(file.fileno())

    def save(self, key: str, run: dict[str, Any]) -> None:
        target = self.path(key)
        if target.exists():
            raise RefusedError(f"{target.name} exists already. A finished run is never replaced.")
        partial = target.with_suffix(".partial")
        with partial.open("w") as file:
            json.dump(run, file, separators=(",", ":"), sort_keys=True)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        partial.rename(target)
        folder = os.open(self.folder, os.O_RDONLY)
        try:
            os.fsync(folder)
        finally:
            os.close(folder)

    def interrupted(self) -> list[Interrupted]:
        """Runs that were started more often than they finished, for whatever reason."""
        path = self.folder / STARTS
        if not path.exists():
            return []
        # The last line can be cut off if the machine stopped while it was written.
        lines = [line for line in path.read_text().split("\n")[:-1] if line]
        starts = Counter(json.loads(line)["key"] for line in lines)
        found = [
            Interrupted(key, count - self.is_done(key)) for key, count in sorted(starts.items())
        ]
        return [item for item in found if item.times > 0]

    def check_same(self, identity: dict[str, Any]) -> None:
        """Refuse to add runs of other code or of another machine to the finished ones."""
        for key, run in self.load().items():
            differing = [
                name
                for name in sorted(identity | run["identity"])
                if identity.get(name) != run["identity"].get(name)
            ]
            if differing:
                raise RefusedError(
                    f"Not the same as in the finished run {key}: {', '.join(differing)}.\n"
                    + "\n".join(
                        f"  {name}: {run['identity'].get(name)} then, {identity.get(name)} now"
                        for name in differing
                    )
                    + "\nMixing them would make the results worthless, so nothing was started."
                    " The finished runs are all still there. Decide what to do with them first."
                )
