"""Customers, endpoints and deliveries for tests of the queue, written straight into the tables."""

import secrets
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.clock import Clock
from webhook_relay.crypto import SecretCipher, generate_signing_secret
from webhook_relay.database import Database, create_engine
from webhook_relay.models import Attempt, Customer, Delivery, Endpoint, Event
from webhook_relay.repositories.queue import InFlightLimits, Reclaimed
from webhook_relay.retry import Randomness, RetryPolicy
from webhook_relay.services.queue import ClaimedDelivery, DeliveryQueue
from webhook_relay.settings import DatabaseSettings

START = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
LEASE_SECONDS = 45.0
# After the first attempt, with the policy below.
RETRY_DELAY_SECONDS = 10.0
# For tests about something else. They never get this far.
NO_LIMITS = InFlightLimits(endpoint=1000, customer=1000)


class ManualClock:
    def __init__(self) -> None:
        self.time = START

    def now(self) -> datetime:
        return self.time

    def advance(self, seconds: float) -> None:
        self.time += timedelta(seconds=seconds)


def retry_policy(
    *,
    max_attempts: int = 10,
    base_seconds: float = RETRY_DELAY_SECONDS,
    factor: float = 4,
    random: Randomness = lambda: 0,
) -> RetryPolicy:
    """The defaults of the worker, without randomness."""
    return RetryPolicy(
        max_attempts=max_attempts,
        base_seconds=base_seconds,
        factor=factor,
        max_seconds=72_000,
        jitter=0.2,
        retry_after_limit_seconds=86_400,
        random=random,
    )


class QueueWorld:
    def __init__(self, sessions: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self.sessions = sessions
        self.clock = clock
        self.key = secrets.token_bytes(32)
        self.cipher = SecretCipher(self.key)
        self.secrets: dict[UUID, bytes] = {}

    def queue(
        self,
        *,
        policy: RetryPolicy | None = None,
        cipher: SecretCipher | None = None,
        lease_seconds: float = LEASE_SECONDS,
        limits: InFlightLimits = NO_LIMITS,
    ) -> DeliveryQueue:
        """The queue as one worker sees it."""
        return DeliveryQueue(
            Database(self.sessions, 5),
            self.clock,
            worker_id=uuid4(),
            key_id=(cipher or self.cipher).key_id,
            lease_seconds=lease_seconds,
            retry_policy=policy or retry_policy(),
            limits=limits,
        )

    async def customer(self) -> UUID:
        customer_id = uuid4()
        async with self.sessions.begin() as session:
            session.add(Customer(id=customer_id, name="Test", created_at=self.clock.now()))
        return customer_id

    async def endpoint(
        self,
        customer_id: UUID,
        url: str = "https://customer.example/",
        *,
        status: str = "active",
        cipher: SecretCipher | None = None,
    ) -> UUID:
        endpoint_id, secret, now = uuid4(), generate_signing_secret(), self.clock.now()
        encrypted = (cipher or self.cipher).encrypt(secret, endpoint_id)
        self.secrets[endpoint_id] = secret
        async with self.sessions.begin() as session:
            session.add(
                Endpoint(
                    id=endpoint_id,
                    customer_id=customer_id,
                    url=url,
                    status=status,
                    secret_ciphertext=encrypted.ciphertext,
                    secret_key_id=encrypted.key_id,
                    created_at=now,
                    updated_at=now,
                )
            )
        return endpoint_id

    async def set_url(self, session: AsyncSession, endpoint_id: UUID, url: str) -> None:
        await session.execute(update(Endpoint).where(Endpoint.id == endpoint_id).values(url=url))

    async def deliveries(
        self, endpoint_id: UUID, count: int = 1, *, due_in: float = 0, payload: bytes = b"{}"
    ) -> list[UUID]:
        """Due one microsecond after each other, so that their order is known."""
        now = self.clock.now()
        ids = []
        async with self.sessions.begin() as session:
            endpoint = await session.get_one(Endpoint, endpoint_id)
            customer_id, generation = endpoint.customer_id, endpoint.generation
            for number in range(count):
                event_id, delivery_id = uuid4(), uuid4()
                session.add(
                    Event(
                        id=event_id,
                        customer_id=customer_id,
                        idempotency_key=str(event_id),
                        payload=payload,
                        payload_sha256=b"h" * 32,
                        created_at=now,
                    )
                )
                await session.flush()
                session.add(
                    Delivery(
                        id=delivery_id,
                        customer_id=customer_id,
                        event_id=event_id,
                        endpoint_id=endpoint_id,
                        endpoint_generation=generation,
                        status="pending",
                        next_attempt_at=now
                        + timedelta(seconds=due_in)
                        - timedelta(microseconds=count - number),
                        created_at=now,
                        updated_at=now,
                    )
                )
                ids.append(delivery_id)
        return ids

    async def new_target(self, count: int = 1) -> tuple[UUID, UUID, list[UUID]]:
        """A new customer with one endpoint and some due deliveries."""
        customer_id = await self.customer()
        endpoint_id = await self.endpoint(customer_id)
        return customer_id, endpoint_id, await self.deliveries(endpoint_id, count)

    async def delivery(self, delivery_id: UUID) -> Delivery:
        async with self.sessions() as session:
            return (await session.scalars(select(Delivery).where(Delivery.id == delivery_id))).one()

    async def attempts(self, delivery_id: UUID) -> Sequence[Attempt]:
        query = (
            select(Attempt)
            .where(Attempt.delivery_id == delivery_id)
            .order_by(Attempt.attempt_number)
        )
        async with self.sessions() as session:
            return (await session.scalars(query)).all()

    async def rows(self, delivery_id: UUID) -> list[dict[str, object]]:
        """Everything stored about a delivery, to show that something changed nothing."""
        found = [await self.delivery(delivery_id), *await self.attempts(delivery_id)]
        return [
            {column.name: getattr(row, column.name) for column in row.__table__.columns}
            for row in found
        ]


@asynccontextmanager
async def queue_world(settings: DatabaseSettings, clock: Clock) -> AsyncIterator[QueueWorld]:
    engine = create_engine(settings)
    try:
        yield QueueWorld(async_sessionmaker(engine, expire_on_commit=False), clock)
    finally:
        await engine.dispose()


async def claim_one(queue: DeliveryQueue) -> ClaimedDelivery:
    claimed = await queue.claim(1)
    assert claimed is not None
    (delivery,) = claimed
    return delivery


async def sweep(queue: DeliveryQueue) -> list[Reclaimed]:
    """Sweep until nothing is left, and return the expired claims that were ended."""
    found: list[Reclaimed] = []
    while True:
        swept = await queue.sweep()
        found += swept.reclaimed
        if not swept.more:
            return found
