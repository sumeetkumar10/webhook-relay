"""The schedule with an invented clock, and the receiver over real connections."""

import asyncio
import json
import ssl
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from loadtest.certificates import TestAuthority
from loadtest.receiver import Receiver, dead_port
from loadtest.schedule import Sending, send_on_schedule


class Time:
    def __init__(self) -> None:
        self.now = 100.0

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def run(
    clock: Time, *, each: float = 0, open_requests: int = 0
) -> tuple[Sending, list[tuple[int, float, float]]]:
    """Each start of a request takes this long. Returns number, planned and real time."""
    sent: list[tuple[int, float, float]] = []

    def send(number: int, planned: float) -> None:
        sent.append((number, planned, clock.now))
        clock.now += each

    sending = send_on_schedule(
        start=101,
        rate=10,
        seconds=2,
        most_open=10,
        now=lambda: clock.now,
        sleep=clock.sleep,
        open_requests=lambda: open_requests,
        send=send,
    )
    return sending, sent


def test_fixed_times() -> None:
    sending, sent = run(Time())
    assert sending.planned == 20
    assert sending.longest_delay < 1e-9
    assert [planned for _, planned, _ in sent] == pytest.approx([101 + n / 10 for n in range(20)])
    assert all(real == pytest.approx(planned) for _, planned, real in sent)


def test_a_late_request_keeps_its_planned_time() -> None:
    """So its response time includes the delay, and nothing is skipped."""
    sending, sent = run(Time(), each=0.15)
    assert [number for number, _, _ in sent] == list(range(20))
    assert sent[-1][1] == pytest.approx(101 + 1.9)
    assert sent[-1][2] == pytest.approx(101 + 19 * 0.15)
    assert sending.longest_delay == pytest.approx(19 * 0.05)


def test_what_cannot_be_sent_is_counted() -> None:
    sending, sent = run(Time(), open_requests=10)
    assert (sending.planned, sending.not_sent, sent) == (20, 20, [])


# The receiver


@asynccontextmanager
async def running(tls: ssl.SSLContext | None = None) -> AsyncIterator[tuple[Receiver, int]]:
    found = Receiver()
    server = await asyncio.start_server(found.handle, "127.0.0.1", 0, ssl=tls)
    try:
        yield found, server.sockets[0].getsockname()[1]
    finally:
        server.close()


def request(path: str, event: str) -> bytes:
    head = f"POST {path} HTTP/1.1\r\nHost: receiver\r\nWebhook-Id: {event}\r\nContent-Length: 2"
    return f"{head}\r\n\r\n{{}}".encode()


async def test_receiver_counts_each_request(tmp_path: Path) -> None:
    authority = TestAuthority(tmp_path)
    trusting = ssl.create_default_context(cafile=authority.ca_file)
    async with running(authority.server_tls("localhost")) as (found, port):
        for path, event in (("/d0/7", "a"), ("/d0/7", "a"), ("/d0/8", "a")):
            reader, writer = await asyncio.open_connection("localhost", port, ssl=trusting)
            writer.write(request(path, event))
            assert (await reader.read()).startswith(b"HTTP/1.1 204")
            writer.close()
    assert found.arrivals == [("a", 7), ("a", 7), ("a", 8)]
    assert found.errors == []


async def test_receiver_answers_after_its_delay() -> None:
    async with running() as (_, port):
        started = time.monotonic()
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(request("/d200/1", "a"))
        await reader.read()
        writer.close()
    assert time.monotonic() - started >= 0.19


async def test_processed_requests_count_even_if_the_sender_is_gone() -> None:
    """As when a worker is killed. A request that never arrived completely does not count."""
    async with running() as (found, port):
        _, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(request("/d100/1", "complete"))
        await writer.drain()
        writer.transport.abort()
        _, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(request("/d0/1", "incomplete")[:-1])
        await writer.drain()
        writer.close()
        async with asyncio.timeout(5):
            while not found.arrivals:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
    assert found.arrivals == [("complete", 1)]


async def test_a_broken_request_is_shown() -> None:
    async with running() as (found, port):
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"POST /wrong HTTP/1.1\r\n\r\n")
        assert await reader.read() == b""
        writer.close()
    assert found.errors == ["ValueError"]


async def test_control_returns_the_arrivals() -> None:
    found = Receiver()
    found.arrivals.append(("a", 1))
    server = await asyncio.start_server(found.control, "127.0.0.1", 0)
    reader, writer = await asyncio.open_connection(*server.sockets[0].getsockname())
    writer.write(b"GET /results HTTP/1.1\r\n\r\n")
    body = (await reader.read()).partition(b"\r\n\r\n")[2]
    writer.close()
    server.close()
    assert json.loads(body) == {"arrivals": [["a", 1]], "errors": []}


async def test_dead_port_hangs() -> None:
    with dead_port("127.0.0.1", 0) as port, pytest.raises(TimeoutError):
        async with asyncio.timeout(0.5):
            await asyncio.open_connection("127.0.0.1", port)
