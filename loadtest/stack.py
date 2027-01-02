"""The containers of one run: a Compose project of its own, with random keys, removed afterwards."""

import asyncio
import base64
import json
import os
import secrets
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx

from loadtest.certificates import TestAuthority
from loadtest.receiver import CONTROL
from loadtest.scenarios import BASELINE_COMMIT, Scenario
from webhook_relay.settings import DatabaseSettings

ROOT = Path(__file__).parent.parent
PROJECT = "webhook-relay-load"
IMAGES = {name: f"webhook-relay-load-service:{name}" for name in ("branch", "main")}
METRICS_PORT = 9100
# Keys and passwords. Everything else may be saved with the results.
SECRET_NAMES = ("PASSWORD", "ENCRYPTION_KEY")


class RunFailedError(Exception):
    """A run could not be measured. It has no result and can be repeated."""


async def execute(
    *command: str, environment: dict[str, str] | None = None, stdin: bytes | None = None
) -> str:
    process = await asyncio.create_subprocess_exec(
        *command,
        cwd=ROOT,
        env=environment,
        stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    output, errors = await process.communicate(stdin)
    if process.returncode:
        tail = errors.decode(errors="replace")[-2000:]
        raise RunFailedError(f"{' '.join(command[:6])} ... failed:\n{tail}")
    return output.decode()


async def build_images(names: set[str]) -> None:
    """The code of this checkout, the load test, and main as it was before this step."""
    builds = []
    if "branch" in names:
        builds.append(execute("docker", "build", "-q", "-t", IMAGES["branch"], "."))
    await asyncio.gather(*builds)
    await execute(
        *("docker", "build", "-q", "--target", "load", "-t", "webhook-relay-load:local", ".")
    )
    if "main" in names:
        archive = ROOT / ".git" / f"loadtest-{secrets.token_hex(4)}.tar"
        try:
            await execute("git", "archive", "--output", str(archive), BASELINE_COMMIT)
            await execute(
                *("docker", "build", "-q", "-t", IMAGES["main"], "-"), stdin=archive.read_bytes()
            )
        finally:
            archive.unlink(missing_ok=True)


@dataclass(frozen=True)
class Container:
    id: str
    service: str
    address: str


class Stack:
    def __init__(self, scenario: Scenario, folder: Path) -> None:
        self.folder = folder
        self.target = "http://api:8000"
        self._scenario = scenario
        self._password = secrets.token_hex(24)
        self.encryption_key = secrets.token_bytes(32)
        # Nothing else of the developer's environment may change a run, and .env is not read.
        self._environment = {
            "PATH": os.defpath + ":/usr/local/bin",
            "HOME": str(Path.home()),
            "WEBHOOK_RELAY_DATABASE_PASSWORD": self._password,
            "WEBHOOK_RELAY_ENCRYPTION_KEY": base64.b64encode(self.encryption_key).decode(),
            "WEBHOOK_RELAY_MAX_IN_FLIGHT_PER_ENDPOINT": str(scenario.endpoint_limit),
            "WEBHOOK_RELAY_MAX_IN_FLIGHT_PER_CUSTOMER": str(scenario.customer_limit),
            "LOAD_FOLDER": str(folder),
            "LOAD_SERVICE_IMAGE": IMAGES[scenario.image],
            "LOAD_USER": f"{os.getuid()}:{os.getgid()}",
        }

    async def compose(self, *arguments: str, **extra: str) -> str:
        files = ("-f", "compose.yaml", "-f", "compose.load.yaml")
        return await execute(
            *("docker", "compose", "--env-file", "/dev/null", "-p", PROJECT, *files, *arguments),
            environment=self._environment | {"LOAD_TARGET": self.target} | extra,
        )

    async def start(self, *services: str, wait: bool = True, **extra: str) -> None:
        waiting = ("--wait",) if wait else ()
        await self.compose("up", "--detach", "--no-build", *waiting, *services, **extra)

    async def start_service(self) -> None:
        """Everything but the workers, which start later in some scenarios."""
        services = ["postgres", "api", "receiver"]
        if self._scenario.image == "branch":
            services.append("metrics")
        if self._scenario.monitoring:
            services += ["prometheus", "grafana"]
        await self.start(*services)

    async def start_workers(self) -> None:
        count = str(self._scenario.workers)
        await self.start("--no-deps", "--scale", f"worker={count}", "worker", wait=False)

    async def remove(self) -> None:
        """Only this project, whose volumes never hold anything else."""
        await self.compose("--profile", "*", "down", "--volumes", "--remove-orphans", "-t", "1")

    async def containers(self) -> list[Container]:
        """Also those that have ended."""
        listed = await self.compose("--profile", "*", "ps", "--all", "--quiet")
        ids = listed.split()
        return [
            Container(
                item["Id"],
                item["Config"]["Labels"]["com.docker.compose.service"],
                next(iter(item["NetworkSettings"]["Networks"].values()))["IPAddress"],
            )
            for item in (await self.inspect(*ids) if ids else [])
        ]

    async def kill(self, container: Container) -> datetime:
        """Returns when the process ended. The command itself takes longer."""
        await execute("docker", "kill", "--signal", "KILL", container.id)
        await self.wait_for_end(container)
        ((state),) = [item["State"] for item in await self.inspect(container.id)]
        return datetime.fromisoformat(state["FinishedAt"])

    async def wait_for_end(self, container: Container) -> None:
        await execute("docker", "wait", container.id)

    async def worker_log(self) -> str:
        return (await self.compose("logs", "--no-log-prefix", "--tail", "30", "worker"))[-3000:]

    async def inspect(self, *ids: str) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = json.loads(await execute("docker", "inspect", *ids))
        return found

    async def container(self, service: str) -> Container:
        return next(item for item in await self.containers() if item.service == service)

    async def database(self) -> DatabaseSettings:
        return DatabaseSettings.model_validate(
            {
                "database_host": (await self.container("postgres")).address,
                "database_password": self._password,
            }
        )

    async def settings_of(self, service: str) -> dict[str, str]:
        """What the process really got, without secrets."""
        (found,) = await self.inspect((await self.container(service)).id)
        pairs = (item.split("=", 1) for item in found["Config"]["Env"])
        return {
            name.removeprefix("WEBHOOK_RELAY_").lower(): value
            for name, value in pairs
            if name.startswith("WEBHOOK_RELAY_") and not name.endswith(SECRET_NAMES)
        }

    async def received(self) -> dict[str, Any]:
        address = (await self.container("receiver")).address
        async with httpx.AsyncClient(trust_env=False, timeout=30) as client:
            found: dict[str, Any] = (await client.get(f"http://{address}:{CONTROL}/results")).json()
        return found


@asynccontextmanager
async def running_stack(scenario: Scenario) -> AsyncIterator[Stack]:
    with tempfile.TemporaryDirectory(prefix="loadtest-") as name:
        folder = Path(name)
        _create_certificates(folder)
        stack = Stack(scenario, folder)
        await stack.remove()  # what an interrupted run left behind
        try:
            yield stack
        finally:
            await stack.remove()


def _create_certificates(folder: Path) -> None:
    # The workers run as another user and read the certificate of the authority from here.
    folder.chmod(0o755)
    TestAuthority(folder).server_file("receiver").chmod(0o600)
