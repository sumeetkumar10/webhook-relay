"""Where and with what a run was made, and whether two runs can be compared."""

import hashlib
import importlib.metadata
import os
import platform
import subprocess
from pathlib import Path
from typing import Any

from loadtest.stack import ROOT, Container, Stack

# A hash of each goes into every result. With a squash merge the commit of a run is not on main, but
# these can be compared with main: git rev-parse main:src
TREES = ("src", "migrations", "loadtest")
FILES = ("compose.yaml", "compose.load.yaml", "Dockerfile", "pyproject.toml", "uv.lock")


def git(*arguments: str) -> str:
    done = subprocess.run(["git", *arguments], cwd=ROOT, capture_output=True, text=True, check=True)
    return done.stdout.rstrip("\n")  # a leading space has a meaning in git status


def uncommitted_changes() -> list[str]:
    """Changed and new files, except below docs: results and tables do not change what runs."""
    status = git("status", "--porcelain", "--", ".", ":!docs")
    return [line[3:] for line in status.splitlines()]


def cpu_model() -> str:
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            return line.partition(":")[2].strip()
    return platform.processor() or platform.machine()


def identity(*, trial: bool) -> dict[str, Any]:
    """All runs of one load test must agree on this."""
    found: dict[str, Any] = {
        "git": {name: git("rev-parse", f"HEAD:{name}") for name in (*TREES, *FILES)},
        "cpu_model": cpu_model(),
        "cores": os.cpu_count(),
        "trial": trial,
    }
    # Trials run while the code still changes, but only what a run uses makes a difference.
    if trial and (changes := git("diff", "HEAD", "--", *TREES, *FILES)):
        found["uncommitted"] = hashlib.sha256(changes.encode()).hexdigest()[:12]
    return found


def describe_machine() -> dict[str, Any]:
    memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1024**3
    return {
        "commit": git("rev-parse", "HEAD"),
        "memory_gib": round(memory, 1),
        "kernel": platform.release(),
    }


async def describe(
    stack: Stack, containers: list[Container], postgres: str | None
) -> dict[str, Any]:
    images = {}
    for item in await stack.inspect(*(container.id for container in containers)):
        service = item["Config"]["Labels"]["com.docker.compose.service"]
        images[service] = {"name": item["Config"]["Image"], "id": item["Image"]}
    versions = {
        "postgres": postgres,
        "locust": importlib.metadata.version("locust"),
        "python": platform.python_version(),
    }
    return describe_machine() | {"images": images, "versions": versions}
