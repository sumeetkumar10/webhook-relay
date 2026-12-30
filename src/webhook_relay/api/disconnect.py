"""Stops work for clients that are gone."""

import asyncio
from collections.abc import Coroutine
from typing import Any

from fastapi import Request
from starlette.requests import ClientDisconnect


# Any stands for what a coroutine yields and is sent, which only asyncio uses.
async def run_while_connected[T](request: Request, work: Coroutine[Any, Any, T]) -> T:
    """Run the work, but cancel it and raise ClientDisconnect if the client disconnects.

    Uvicorn does not cancel a request when its client goes away. Call this only after the whole body
    was read, because it receives and drops all further messages.
    """
    task = asyncio.create_task(work)
    disconnect = asyncio.create_task(_wait_for_disconnect(request))
    try:
        await asyncio.wait({task, disconnect}, return_when=asyncio.FIRST_COMPLETED)
        if not task.done():
            raise ClientDisconnect
        return task.result()
    finally:
        task.cancel()
        disconnect.cancel()


async def _wait_for_disconnect(request: Request) -> None:
    while (await request.receive())["type"] != "http.disconnect":
        pass
