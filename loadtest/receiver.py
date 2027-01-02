"""The receiver of the load test: HTTPS with a test certificate, and a memory of what arrived.

    /d20/3     endpoint number 3, answers 204 after 20 ms

Port 8443 is HTTPS, 8080 plain HTTP, 8444 is dead: connecting to it hangs. Port 8081 is for the load
test itself. GET /results returns what was counted.

It runs in one process, like most of what it is compared with. It does not check signatures: that
costs CPU time here, and the tests of the service cover it.
"""

import argparse
import asyncio
import json
import socket
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from loadtest.certificates import server_context

HTTPS, HTTP, DEAD, CONTROL = 8443, 8080, 8444, 8081


class Receiver:
    def __init__(self) -> None:
        # Event id and endpoint number, once for each request that was processed.
        self.arrivals: list[tuple[str, int]] = []
        self.errors: list[str] = []

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            _, delay, endpoint = head[0].split(" ")[1].split("/")
            headers = {
                name.lower(): value.strip()
                for name, _, value in (line.partition(":") for line in head[1:] if line)
            }
            await reader.readexactly(int(headers["content-length"]))
            await asyncio.sleep(int(delay.removeprefix("d")) / 1000)
            # Done, whether or not the sender is still there to hear about it. A real receiver
            # would not undo its work either.
            self.arrivals.append((headers["webhook-id"], int(endpoint)))
            writer.write(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass  # the sender is gone
        except Exception as error:  # shown in the results, so that it cannot go unnoticed
            self.errors.append(type(error).__name__)
        finally:
            writer.close()

    async def control(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        body = json.dumps({"arrivals": self.arrivals, "errors": self.errors}).encode()
        head = f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n"
        writer.write(head.encode() + body)
        await writer.drain()
        writer.close()


@contextmanager
def dead_port(host: str, port: int) -> Iterator[int]:
    """A port where connecting hangs: its queue is full, and nobody accepts from it."""
    with socket.socket() as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((host, port))
        server.listen(0)
        taken = server.getsockname()[1]
        waiting = [socket.socket() for _ in range(4)]
        for client in waiting:
            client.setblocking(False)
            client.connect_ex(("127.0.0.1", taken))
        try:
            yield taken
        finally:
            for client in waiting:
                client.close()


async def serve(certificate: Path) -> None:
    receiver = Receiver()
    tls = server_context(certificate)
    # A long queue, so that a burst of connections is not refused before it is seen.
    await asyncio.start_server(receiver.handle, "0.0.0.0", HTTPS, ssl=tls, backlog=1024)
    await asyncio.start_server(receiver.handle, "0.0.0.0", HTTP, backlog=1024)
    await asyncio.start_server(receiver.control, "0.0.0.0", CONTROL)
    with dead_port("0.0.0.0", DEAD):
        print("ready", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("certificate", type=Path)
    asyncio.run(serve(parser.parse_args().certificate))
