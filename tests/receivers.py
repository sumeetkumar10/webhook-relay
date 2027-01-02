"""Local receivers and controlled DNS. Nothing here leaves this machine."""

import asyncio
import socket
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import pytest


@dataclass(frozen=True)
class Request:
    line: str
    headers: dict[str, str]
    body: bytes = field(repr=False)


type Respond = Callable[[Request, asyncio.StreamWriter], Awaitable[None]]


def answer(status: int = 204, headers: Sequence[str] = (), body: bytes = b"") -> Respond:
    async def respond(_: Request, writer: asyncio.StreamWriter) -> None:
        lines = [f"HTTP/1.1 {status} Test", f"Content-Length: {len(body)}", *headers, "", ""]
        writer.write("\r\n".join(lines).encode() + body)
        await writer.drain()

    return respond


@dataclass
class LocalReceiver:
    respond: Respond
    port: int = 0
    connections: int = 0
    requests: list[Request] = field(default_factory=list)
    # Failures in the test's own respond function, so that they cannot go unnoticed.
    errors: list[Exception] = field(default_factory=list)
    server_names: list[str | None] = field(default_factory=list)
    _tasks: set[asyncio.Task[None]] = field(default_factory=set)

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)
        self.connections += 1
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            headers = {
                name.lower(): value.strip()
                for name, _, value in (line.partition(":") for line in head[1:] if line)
            }
            body = await reader.readexactly(int(headers.get("content-length", "0")))
            request = Request(head[0], headers, body)
            self.requests.append(request)
            await self.respond(request, writer)
        except (ConnectionError, asyncio.IncompleteReadError, asyncio.CancelledError):
            pass  # the client gave up, or the test ends
        except Exception as error:
            self.errors.append(error)
        finally:
            self._tasks.discard(task)
            writer.close()

    async def stop(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)


@asynccontextmanager
async def running_receiver(
    respond: Respond, *, host: str = "127.0.0.1", port: int = 0, tls: ssl.SSLContext | None = None
) -> AsyncIterator[LocalReceiver]:
    receiver = LocalReceiver(respond)
    if tls is not None:
        tls.sni_callback = lambda _, name, __: receiver.server_names.append(name)
    server = await asyncio.start_server(receiver.handle, host, port, ssl=tls)
    receiver.port = server.sockets[0].getsockname()[1]
    try:
        yield receiver
    finally:
        server.close()
        await receiver.stop()
    assert receiver.errors == []


class FakeDns:
    """Answers lookups below .test and .example from a table. Every other name is unknown."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.lookups: list[str] = []
        self._answers: dict[str, list[list[str]]] = {}
        self._real: Callable[..., object] = socket.getaddrinfo
        monkeypatch.setattr(socket, "getaddrinfo", self._look_up)

    def set(self, name: str, *answers: list[str]) -> None:
        """One list of addresses per lookup. The last one is repeated."""
        self._answers[name] = list(answers)

    # The signature belongs to the socket module and its arguments are only passed on.
    def _look_up(self, host: object, port: object, *args: object, **kwargs: object) -> object:
        name = host.decode() if isinstance(host, bytes) else str(host)
        if not name.endswith((".test", ".example")):
            if name not in {"localhost", "127.0.0.1", "127.0.0.2", "127.0.0.3", "::1", "None"}:
                raise AssertionError("A test looked up a name outside its table")
            return self._real(host, port, *args, **kwargs)
        self.lookups.append(name)
        answers = self._answers.get(name, [[]])
        addresses = answers.pop(0) if len(answers) > 1 else answers[0]
        if not addresses:
            raise socket.gaierror(socket.EAI_NONAME, "unknown")
        return [
            (
                socket.AF_INET6 if ":" in address else socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                (address, port),
            )
            for address in addresses
        ]
