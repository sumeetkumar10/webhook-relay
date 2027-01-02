"""Customers, endpoints and waiting deliveries of one run, and what became of them."""

import asyncio
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from sqlalchemy import text

from loadtest.receiver import DEAD, HTTP, HTTPS
from loadtest.scenarios import PAYLOAD_BYTES, Scenario
from loadtest.stack import RunFailedError, Stack
from webhook_relay.clock import SystemClock
from webhook_relay.crypto import SecretCipher
from webhook_relay.database import Database
from webhook_relay.ids import IdPrefix, format_id
from webhook_relay.services.api_keys import ApiKeyService
from webhook_relay.services.customers import CustomerService
from webhook_relay.services.endpoints import EndpointService
from webhook_relay.url_policy import UrlPolicy, parse_receiver

SLOW_ANSWER_MS = 5000

INSERT_BACKLOG = (
    """
    INSERT INTO events (id, customer_id, idempotency_key, payload, payload_sha256, created_at)
    SELECT gen_random_uuid(), e.customer_id, e.id || '-' || i, convert_to(:payload, 'UTF8'),
        sha256(convert_to(:payload, 'UTF8')), now()
    FROM endpoints e, generate_series(1, :count) i
    """,
    # One event for each delivery, so that E and F have the same number of both.
    """
    INSERT INTO deliveries (id, customer_id, event_id, endpoint_id, status, next_attempt_at,
        created_at)
    SELECT gen_random_uuid(), ev.customer_id, ev.id, left(ev.idempotency_key, 36)::uuid, 'pending',
        now(), now()
    FROM events ev
    """,
)
# The last attempt is the one that decided.
DELIVERIES = text("""
    SELECT d.event_id, d.endpoint_id, d.status, d.created_at, d.completed_at,
        first.started_at AS first_claimed, last.started_at AS last_claimed
    FROM deliveries d
    LEFT JOIN attempts first ON first.delivery_id = d.id AND first.attempt_number = 1
    LEFT JOIN attempts last ON last.delivery_id = d.id AND last.attempt_number = d.attempts_total
    WHERE d.endpoint_id = ANY(:endpoints)
""")
UNFINISHED = text(
    "SELECT count(*) FROM deliveries WHERE endpoint_id = ANY(:endpoints) AND completed_at IS NULL"
)
# An attempt that started before the kill and never got a result belonged to the killed worker: the
# other one finishes its attempts, also those that started at the same time.
HELD_AT_KILL = text("""
    SELECT d.completed_at FROM attempts a JOIN deliveries d ON d.id = a.delivery_id
    WHERE a.started_at <= :killed_at AND a.outcome IN ('crashed', 'in_progress')
        AND d.endpoint_id = ANY(:endpoints)
""")


@dataclass(frozen=True)
class DeliveryRow:
    event_id: UUID
    endpoint_id: UUID
    status: str
    created_at: datetime
    completed_at: datetime | None
    first_claimed: datetime | None
    last_claimed: datetime | None


@dataclass
class World:
    database: Database
    api_keys: list[str] = field(default_factory=list, repr=False)
    # Healthy endpoints of each customer, with the number that the receiver knows.
    healthy: list[dict[UUID, int]] = field(default_factory=list)

    @property
    def numbers(self) -> dict[UUID, int]:
        return {key: value for endpoints in self.healthy for key, value in endpoints.items()}

    async def deliveries(self, endpoints: Sequence[UUID] | None = None) -> list[DeliveryRow]:
        chosen = list(self.numbers) if endpoints is None else list(endpoints)
        rows = await self.database.transaction(
            lambda session: session.execute(DELIVERIES, {"endpoints": chosen})
        )
        return [DeliveryRow(*row) for row in rows]

    async def unfinished(self) -> int:
        endpoints = {"endpoints": list(self.numbers)}
        count: int = (
            await self.database.transaction(lambda session: session.scalars(UNFINISHED, endpoints))
        ).one()
        return count

    async def wait_until_done(self, seconds: float) -> bool:
        """Wait for all healthy deliveries. Returns False if it takes too long."""
        end = time.time() + seconds
        while await self.unfinished():
            if time.time() >= end:
                return False
            await asyncio.sleep(0.25)
        return True

    async def held_at_kill(self, killed_at: datetime) -> list[datetime | None]:
        """When each delivery of the killed worker was done after all."""
        parameters = {"killed_at": killed_at, "endpoints": list(self.numbers)}
        rows = await self.database.transaction(
            lambda session: session.scalars(HELD_AT_KILL, parameters)
        )
        return list(rows)

    async def backlog(self, per_endpoint: int) -> None:
        payload = '{"data":"' + "x" * (PAYLOAD_BYTES - 11) + '"}'
        for statement in INSERT_BACKLOG:
            parameters = {"payload": payload, "count": per_endpoint}
            used = {name: value for name, value in parameters.items() if f":{name}" in statement}
            await self.database.transaction(
                lambda session, sql=statement, values=used: session.execute(  # type: ignore[misc]
                    text(sql), values
                )
            )
        # A database that has been running has statistics. Without them Postgres may choose plans
        # that a real backlog would never see.
        await self.database.transaction(lambda session: session.execute(text("ANALYZE")))

    def accepted_by_backlog(self, rows: Sequence[DeliveryRow]) -> dict[str, list[int]]:
        numbers = self.numbers
        return {format_id(IdPrefix.EVENT, row.event_id): [numbers[row.endpoint_id]] for row in rows}


async def create_world(stack: Stack, database: Database, scenario: Scenario) -> World:
    clock = SystemClock()
    receivers = frozenset(parse_receiver(f"receiver:{port}") for port in (HTTPS, HTTP, DEAD))
    endpoints = EndpointService(
        database,
        clock,
        SecretCipher(stack.encryption_key),
        UrlPolicy(frozenset({443}), receivers),
        max_active=1000,
    )
    base = f"https://receiver:{HTTPS}" if scenario.https else f"http://receiver:{HTTP}"
    world = World(database)
    number = 0
    for customer in range(scenario.customers):
        customer_id = await CustomerService(database, clock).create(f"Load {customer + 1}")
        key = await ApiKeyService(database, clock).create(customer_id)
        world.api_keys.append(key.plaintext)
        healthy: dict[UUID, int] = {}
        for _ in range(scenario.endpoints):
            number += 1
            made = await endpoints.register(customer_id, f"{base}/d{scenario.answer_ms}/{number}")
            healthy[made.endpoint.id] = number
        world.healthy.append(healthy)
        if scenario.with_slow_and_dead and customer < 2:
            url = (
                f"https://receiver:{HTTPS}/d{SLOW_ANSWER_MS}/0"
                if customer == 0
                else f"https://receiver:{DEAD}/d0/0"
            )
            await endpoints.register(customer_id, url)
    if len(world.numbers) != scenario.customers * scenario.endpoints:
        raise RunFailedError("Not all endpoints were created")
    return world
