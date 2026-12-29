"""Ways to make Postgres unreachable or silent."""

import asyncio
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from pydantic import SecretStr

from webhook_relay.settings import DatabaseSettings


class FreezableProxy:
    """Forwards TCP to Postgres. While frozen, connections stay open but nothing gets through."""

    # Set to a part of a statement to freeze at the first COMMIT that is sent after it. Postgres
    # still receives that COMMIT, but its answer is lost.
    freeze_at_commit_after: bytes | None = None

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
        for pump in (self._pump(reader, up_writer, True), self._pump(up_reader, writer, False)):
            self._tasks.add(asyncio.create_task(pump))

    async def _pump(
        self, source: asyncio.StreamReader, sink: asyncio.StreamWriter, to_postgres: bool
    ) -> None:
        armed = False
        try:
            while data := await source.read(65536):
                await self._flowing.wait()
                if to_postgres and self.freeze_at_commit_after is not None:
                    armed = armed or self.freeze_at_commit_after in data
                    if armed and b"COMMIT" in data:
                        self.freeze()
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
