import asyncio
import socket
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from conftest import api_settings, running_client
from pydantic import SecretStr
from sqlalchemy import text

from webhook_relay.api.app import create_app
from webhook_relay.database import create_engine
from webhook_relay.services.readiness import ReadinessService
from webhook_relay.settings import DatabaseSettings


class FreezableProxy:
    """Forwards TCP to Postgres. While frozen, connections stay open but nothing gets through."""

    def __init__(self, target: DatabaseSettings) -> None:
        self._target = target
        self._flowing = asyncio.Event()
        self._flowing.set()
        self._tasks: set[asyncio.Task[None]] = set()
        self.port = 0

    def freeze(self) -> None:
        self._flowing.clear()

    def thaw(self) -> None:
        self._flowing.set()

    @asynccontextmanager
    async def run(self) -> AsyncIterator["FreezableProxy"]:
        server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = server.sockets[0].getsockname()[1]
        try:
            yield self
        finally:
            server.close()
            for task in self._tasks:
                task.cancel()
            await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        up_reader, up_writer = await asyncio.open_connection(
            self._target.database_host, self._target.database_port
        )
        for source, sink in ((reader, up_writer), (up_reader, writer)):
            task = asyncio.create_task(self._pump(source, sink))
            self._tasks.add(task)

    async def _pump(self, source: asyncio.StreamReader, sink: asyncio.StreamWriter) -> None:
        try:
            while data := await source.read(65536):
                await self._flowing.wait()
                sink.write(data)
                await sink.drain()
        except ConnectionError:
            pass
        finally:
            sink.close()


def unreachable_database() -> DatabaseSettings:
    with socket.socket() as unused:
        unused.bind(("127.0.0.1", 0))
        port = unused.getsockname()[1]
    return DatabaseSettings(
        database_host="127.0.0.1", database_port=port, database_password=SecretStr("unused")
    )


async def test_ready_with_postgres(database: DatabaseSettings) -> None:
    async with running_client(create_app(api_settings(database))) as client:
        ready = await client.get("/readyz")
        healthy = await client.get("/healthz")
    assert (ready.status_code, ready.json()) == (200, {"status": "ok"})
    assert (healthy.status_code, healthy.json()) == (200, {"status": "ok"})


async def test_postgres_down() -> None:
    async with running_client(create_app(api_settings(unreachable_database()))) as client:
        ready = await client.get("/readyz")
        healthy = await client.get("/healthz")
    assert (ready.status_code, ready.json()) == (503, {"status": "unavailable"})
    assert healthy.status_code == 200


async def test_database_refuses_us(database: DatabaseSettings) -> None:
    for wrong in ({"database_name": "no_such_database"}, {"database_password": "wrong"}):
        async with running_client(create_app(api_settings(database, **wrong))) as client:
            assert (await client.get("/readyz")).status_code == 503


async def test_postgres_never_answers_a_new_connection() -> None:
    async def accept_and_wait(_: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await asyncio.sleep(30)
        finally:
            writer.close()

    server = await asyncio.start_server(accept_and_wait, "127.0.0.1", 0)
    settings = api_settings(
        DatabaseSettings(
            database_host="127.0.0.1",
            database_port=server.sockets[0].getsockname()[1],
            database_password=SecretStr("unused"),
        ),
        readiness_timeout_seconds=0.3,
    )
    async with running_client(create_app(settings)) as client:
        started = time.monotonic()
        ready = await client.get("/readyz")
        elapsed = time.monotonic() - started
        healthy = await client.get("/healthz")
    server.close()
    assert ready.status_code == 503
    assert elapsed < 1.5
    assert healthy.status_code == 200


async def test_hung_connection_is_discarded(database: DatabaseSettings) -> None:
    async with FreezableProxy(database).run() as proxy:
        engine = create_engine(
            database.model_copy(update={"database_host": "127.0.0.1", "database_port": proxy.port})
        )
        readiness = ReadinessService(engine, timeout_seconds=0.5)

        async def backend_pid() -> int:
            async with engine.connect() as connection:
                pid: int = (await connection.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                return pid

        first_pid = await backend_pid()
        assert await readiness.is_ready()
        assert await backend_pid() == first_pid

        proxy.freeze()
        started = time.monotonic()
        assert not await readiness.is_ready()
        assert time.monotonic() - started < 1.5

        proxy.thaw()
        assert await readiness.is_ready()
        assert await backend_pid() != first_pid
        await engine.dispose()


async def test_routes_while_postgres_hangs(database: DatabaseSettings) -> None:
    async with FreezableProxy(database).run() as proxy:
        settings = api_settings(
            database,
            database_host="127.0.0.1",
            database_port=proxy.port,
            readiness_timeout_seconds=0.5,
            shutdown_timeout_seconds=1,
        )
        async with running_client(create_app(settings)) as client:
            assert (await client.get("/readyz")).status_code == 200
            proxy.freeze()
            assert (await client.get("/readyz")).status_code == 503
            assert (await client.get("/healthz")).status_code == 200
            proxy.thaw()
            assert (await client.get("/readyz")).status_code == 200


async def test_shutdown_does_not_wait_for_a_hung_postgres(database: DatabaseSettings) -> None:
    async with FreezableProxy(database).run() as proxy:
        settings = api_settings(
            database,
            database_host="127.0.0.1",
            database_port=proxy.port,
            shutdown_timeout_seconds=0.3,
        )
        async with running_client(create_app(settings)) as client:
            assert (await client.get("/readyz")).status_code == 200
            proxy.freeze()
            started = time.monotonic()
        assert time.monotonic() - started < 1.5
