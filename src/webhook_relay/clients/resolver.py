"""DNS lookups that can neither block the event loop nor delay the end of the process."""

import asyncio
import contextlib
import socket
import threading
from ipaddress import ip_address

from webhook_relay.addresses import IpAddress


class ResolutionError(Exception):
    """The name has no address, or the lookup failed."""


class Resolver:
    """Uses the resolver of the system, in at most this many threads at once.

    A system lookup cannot be cancelled. If its caller gives up, it keeps its thread until it ends.
    The threads are daemons, because Python waits for the threads of an ordinary pool when it exits.
    """

    def __init__(self, max_threads: int) -> None:
        self._free_threads = asyncio.Semaphore(max_threads)

    async def resolve(self, host: str, port: int) -> list[IpAddress]:
        """All addresses of the host, in the order of the system. Never empty."""
        await self._free_threads.acquire()
        loop = asyncio.get_running_loop()
        answer: asyncio.Future[list[IpAddress]] = loop.create_future()

        def finish(addresses: list[IpAddress]) -> None:
            self._free_threads.release()
            if answer.done():
                return  # the caller gave up
            if addresses:
                answer.set_result(addresses)
            else:
                answer.set_exception(ResolutionError("The host name cannot be resolved"))

        def look_up() -> None:
            addresses = _look_up(host, port)
            # The loop is closed if the process is ending.
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(finish, addresses)

        try:
            threading.Thread(target=look_up, name="dns", daemon=True).start()
        except RuntimeError:  # the system has no more threads
            self._free_threads.release()
            raise
        return await answer


def _look_up(host: str, port: int) -> list[IpAddress]:
    try:
        found = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError):
        return []
    return list(dict.fromkeys(ip_address(sockaddr[0]) for *_, sockaddr in found))
