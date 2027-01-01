"""The receiver from the README, as a real process beside a real worker."""

import asyncio
import base64
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from queue_world import queue_world
from worker_world import until_status, worker_process, worker_settings

from webhook_relay.clock import SystemClock
from webhook_relay.crypto import format_signing_secret
from webhook_relay.settings import DatabaseSettings
from webhook_relay.signing import sign

RECEIVER = Path(__file__).parent.parent / "examples" / "receiver.py"
SECRET = b"s" * 32


@asynccontextmanager
async def receiver_process(
    secret: str, *options: str
) -> AsyncIterator[tuple[asyncio.StreamReader, int]]:
    process = await asyncio.create_subprocess_exec(
        *(sys.executable, "-I", str(RECEIVER), "--port", "0", *options),
        env={"RECEIVER_SECRET": secret},
        stdout=asyncio.subprocess.PIPE,
    )
    assert process.stdout is not None
    try:
        async with asyncio.timeout(10):
            first = (await process.stdout.readline()).decode()
        assert first.startswith("listening on port ")
        yield process.stdout, int(first.split()[-1])
    finally:
        process.kill()
        await process.wait()


async def next_line(output: asyncio.StreamReader) -> str:
    async with asyncio.timeout(10):
        return (await output.readline()).decode().strip()


async def test_worker_delivers_to_the_demo_receiver(
    own_database: DatabaseSettings, tmp_path: Path
) -> None:
    """Independent verification of the signature: the receiver shares no code with the service."""
    payload = b'{ "type":"order.paid",\n "n": "Zo\xc3\xab", "n": 1.0 }'
    async with queue_world(own_database, SystemClock()) as world:
        endpoint_id = await world.endpoint(await world.customer())
        secret = format_signing_secret(world.secrets[endpoint_id])
        async with receiver_process(secret) as (output, port):
            settings = worker_settings(own_database, world, port)
            async with world.sessions.begin() as session:
                await world.set_url(session, endpoint_id, f"http://127.0.0.1:{port}/webhooks")
            (delivery_id,) = await world.deliveries(endpoint_id, payload=payload)
            async with worker_process(settings, tmp_path):
                await until_status(world, delivery_id, "succeeded")
            event_id = (await world.delivery(delivery_id)).event_id
            expected = f"verified: evt_{event_id.hex}, {len(payload)} bytes, new"
            assert await next_line(output) == expected


async def test_demo_receiver_refuses_what_is_not_genuine() -> None:
    now = SystemClock().now()
    good = sign(SECRET, "evt_1", now, b"{}")
    old = sign(SECRET, "evt_1", now.replace(year=now.year - 1), b"{}")
    async with (
        receiver_process(format_signing_secret(SECRET)) as (output, port),
        httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", trust_env=False) as client,
    ):
        for headers, body, status, line in (
            (good, b"{}", 204, "verified: evt_1, 2 bytes, new"),
            (good, b"{}", 204, "verified: evt_1, 2 bytes, duplicate"),
            (good, b"{ }", 400, "refused: the signature is wrong"),
            ({**good, "webhook-id": "evt_2"}, b"{}", 400, "refused: the signature is wrong"),
            (sign(b"x" * 32, "evt_1", now, b"{}"), b"{}", 400, "refused: the signature is wrong"),
            (old, b"{}", 400, "refused: the timestamp is too old or in the future"),
            ({}, b"{}", 400, "refused: headers are missing"),
        ):
            assert (await client.post("/", content=body, headers=headers)).status_code == status
            assert await next_line(output) == line


async def test_demo_receiver_can_fail() -> None:
    headers = sign(SECRET, "evt_1", SystemClock().now(), b"{}")
    async with (
        receiver_process(format_signing_secret(SECRET), "--status", "500") as (output, port),
        httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", trust_env=False) as client,
    ):
        for _ in range(2):
            assert (await client.post("/", content=b"{}", headers=headers)).status_code == 500
            assert await next_line(output) == "verified: evt_1, 2 bytes, answering 500"
        assert (await client.post("/", content=b"{ }", headers=headers)).status_code == 400


@pytest.mark.parametrize("secret", ["", "whsec_", "whsec_???", base64.b64encode(SECRET).decode()])
async def test_demo_receiver_needs_a_secret(secret: str) -> None:
    process = await asyncio.create_subprocess_exec(
        *(sys.executable, "-I", str(RECEIVER), "--port", "0"),
        env={"RECEIVER_SECRET": secret},
        stderr=asyncio.subprocess.PIPE,
    )
    _, error = await asyncio.wait_for(process.communicate(), 10)
    assert process.returncode == 1
    assert b"Set RECEIVER_SECRET" in error
