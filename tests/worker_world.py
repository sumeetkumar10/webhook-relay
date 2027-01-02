"""Runs workers for tests, inside this process or as real processes."""

import asyncio
import base64
import os
import signal
import sys
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from uuid import UUID

from queue_world import QueueWorld
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from webhook_relay.clock import Clock
from webhook_relay.database import Database, create_engine
from webhook_relay.metrics import WorkerMetrics
from webhook_relay.services.delivery_worker import DeliveryWorker
from webhook_relay.settings import DatabaseSettings, WorkerSettings
from webhook_relay.worker import DATABASE_CONNECTIONS, create_worker

# As short as possible, so that a test can wait for a lease to expire.
FAST: dict[str, object] = {
    "database_timeout_seconds": 1.0,
    "request_timeout_seconds": 1.0,
    "connect_timeout_seconds": 1.0,
    "result_timeout_seconds": 1.0,
    "lease_seconds": 3.2,
    "poll_interval_seconds": 0.05,
    "sweep_interval_seconds": 0.05,
    "backoff_base_seconds": 0.01,
    "backoff_factor": 1.0,
}


def worker_settings(
    database: DatabaseSettings, world: QueueWorld, *ports: int, **overrides: object
) -> WorkerSettings:
    """Allows receivers on these ports of this machine."""
    return WorkerSettings.model_validate(
        {
            **database.model_dump(),
            "encryption_key": base64.b64encode(world.key).decode(),
            "receiver_allowlist": ",".join(f"127.0.0.1:{port}" for port in ports),
            **FAST,
            **overrides,
        }
    )


@dataclass
class RunningWorker:
    worker: DeliveryWorker
    metrics: WorkerMetrics
    engine: AsyncEngine
    task: asyncio.Task[bool]


@asynccontextmanager
async def running_worker(
    settings: WorkerSettings,
    clock: Clock | None = None,
    prepare: Callable[[DeliveryWorker], None] = lambda _: None,
) -> AsyncIterator[RunningWorker]:
    """A worker that is stopped cleanly at the end, which must succeed in time."""
    engine = create_engine(settings, max_connections=DATABASE_CONNECTIONS)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    database = Database(sessions, settings.database_timeout_seconds)
    metrics = WorkerMetrics()
    worker = create_worker(settings, database, clock, metrics=metrics)
    prepare(worker)
    task = asyncio.create_task(worker.run())
    try:
        yield RunningWorker(worker, metrics, engine, task)
        worker.stop()
        async with asyncio.timeout(settings.shutdown_seconds()):
            await task
    finally:
        task.cancel()
        await engine.dispose()


async def until(condition: Callable[[], bool], seconds: float = 10) -> None:
    async with asyncio.timeout(seconds):
        while not condition():  # noqa: ASYNC110 - the conditions have no event
            await asyncio.sleep(0.01)


async def until_status(
    world: QueueWorld, delivery_id: UUID, status: str, seconds: float = 10
) -> None:
    async with asyncio.timeout(seconds):
        while (await world.delivery(delivery_id)).status != status:  # noqa: ASYNC110
            await asyncio.sleep(0.02)


@dataclass
class WorkerProcess:
    process: asyncio.subprocess.Process
    log: list[str] = field(default_factory=list)

    def terminate(self) -> None:
        self.process.send_signal(signal.SIGTERM)

    async def kill(self) -> None:
        """SIGKILL: the process gets no chance to clean up."""
        self.process.kill()
        assert await self.process.wait() == -signal.SIGKILL

    async def exit_code(self, seconds: float) -> int:
        async with asyncio.timeout(seconds):
            return await self.process.wait()

    @property
    def text(self) -> str:
        return "".join(self.log)


@asynccontextmanager
async def worker_process(
    settings: WorkerSettings, folder: Path, patch: str = ""
) -> AsyncIterator[WorkerProcess]:
    """A real worker process. The patch is Python code that runs before it starts."""
    environment = {
        name: value
        for name, value in os.environ.items()  # noqa: TID251 - for the child process
        if not name.startswith("WEBHOOK_RELAY_")
    }
    values = settings.model_dump(exclude_none=True, exclude={"receiver_allowlist"})
    values |= {
        "database_password": settings.database_password.get_secret_value(),
        "encryption_key": settings.encryption_key.get_secret_value(),
        "allowed_endpoint_ports": ",".join(map(str, settings.allowed_endpoint_ports)),
        "receiver_allowlist": ",".join(
            f"{receiver.host}:{receiver.port}" for receiver in settings.receiver_allowlist
        ),
    }
    environment |= {f"WEBHOOK_RELAY_{name.upper()}": str(value) for name, value in values.items()}
    code = f"import sys\nfrom webhook_relay.worker import main\n{patch}\nsys.exit(main())"
    process = await asyncio.create_subprocess_exec(
        *(sys.executable, "-c", code),
        env=environment,
        cwd=folder,  # away from the developer's .env
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    running = WorkerProcess(process)
    assert process.stderr is not None

    async def collect(stream: asyncio.StreamReader) -> None:
        async for line in stream:
            running.log.append(line.decode())

    collector = asyncio.create_task(collect(process.stderr))
    try:
        yield running
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()
        await collector
