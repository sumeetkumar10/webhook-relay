"""Workers, disables, enables, replays and new events at random, all at once, on the same tables.

A trigger that exists only here writes down every change of a delivery. So the test sees not only
that the tables add up at the end, but also that every single step was allowed. A second one counts
what is in flight after every claim.
"""

import asyncio
import itertools
import random
from collections import Counter
from dataclasses import dataclass
from uuid import UUID

from queue_world import QueueWorld, queue_world, retry_policy
from sqlalchemy import select, text

from webhook_relay.clock import SystemClock
from webhook_relay.database import Database
from webhook_relay.errors import DeliveryNotFailedError, EndpointDisabledError
from webhook_relay.models import Attempt, Delivery, ErrorType
from webhook_relay.repositories.queue import Claim, InFlightLimits
from webhook_relay.services.endpoints import EndpointService
from webhook_relay.services.events import EventService
from webhook_relay.services.queue import DeliveryQueue
from webhook_relay.services.replay import ReplayService
from webhook_relay.settings import DatabaseSettings
from webhook_relay.url_policy import UrlPolicy

SEED = 20261230
WORKERS = 5
LEASE_SECONDS = 0.15
MAX_ATTEMPTS = 3
CUSTOMERS, ENDPOINTS, BACKLOG = 3, 3, 20
# Three endpoints together could exceed the limit of their customer, so both limits are reached.
LIMITS = InFlightLimits(endpoint=3, customer=5)
# The random phase goes on until this many events were accepted and everything below has happened
# this often. A fixed number of rounds would depend on the speed of the machine.
EVENTS, OFTEN = 60, 5
CHANGES = ["claim", "success", "release", "crash, retried", "crash, final", "failure, retried"]
CHANGES += ["failure, final", "gone", "stop", "replay"]
ANSWERS = ["dropped", "bulk", "disable", "DeliveryNotFailedError", "EndpointDisabledError"]

CHANGE_LOG = (
    """
CREATE TABLE changes (
    number bigserial PRIMARY KEY, delivery_id uuid, before text, after text, reason text,
    fence bigint, total int, budget int, budget_after int,
    generation bigint, endpoint_generation bigint, endpoint_status text
)
""",
    """
CREATE FUNCTION note_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO changes (delivery_id, before, after, reason, fence, total, budget, budget_after,
        generation, endpoint_generation, endpoint_status)
    SELECT NEW.id, OLD.status, NEW.status, NEW.failure_reason, NEW.fence - OLD.fence,
        NEW.attempts_total - OLD.attempts_total, NEW.attempts_in_budget - OLD.attempts_in_budget,
        NEW.attempts_in_budget, NEW.endpoint_generation, e.generation, e.status
    FROM endpoints e WHERE e.id = NEW.endpoint_id;
    RETURN NULL;
END $$
""",
    "CREATE TRIGGER note_change AFTER UPDATE ON deliveries FOR EACH ROW"
    " EXECUTE FUNCTION note_change()",
)

# Two open transactions do not see each other's claims. The lock makes the second one wait until the
# first has committed, so that no overlap goes unnoticed if the claim itself forgets to lock.
LIMIT_LOG = (
    "CREATE TABLE claims (by_endpoint int, by_customer int)",
    """
CREATE FUNCTION count_in_flight() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE claimed record;
BEGIN
    FOR claimed IN
        SELECT DISTINCT customer_id, endpoint_id FROM changed WHERE status = 'in_flight'
    LOOP
        PERFORM pg_advisory_xact_lock(hashtextextended(claimed.customer_id::text, 0));
        INSERT INTO claims
        SELECT count(*) FILTER (WHERE endpoint_id = claimed.endpoint_id), count(*)
        FROM deliveries WHERE customer_id = claimed.customer_id AND status = 'in_flight';
    END LOOP;
    RETURN NULL;
END $$
""",
    "CREATE TRIGGER count_in_flight AFTER UPDATE ON deliveries REFERENCING NEW TABLE AS changed"
    " FOR EACH STATEMENT EXECUTE FUNCTION count_in_flight()",
)


@dataclass(frozen=True)
class Change:
    delivery_id: UUID
    before: str
    after: str
    reason: str | None
    fence: int
    total: int
    budget: int
    budget_after: int
    generation: int
    endpoint_generation: int
    endpoint_status: str

    def name(self) -> str:
        """Which row of the table in PLAN.md section 6 this is. Fails if there is none."""
        is_current = self.generation == self.endpoint_generation
        is_active = self.endpoint_status == "active"
        counts = (self.fence, self.total, self.budget)
        match self.before, self.after, self.reason:
            case "pending", "in_flight", None if counts == (1, 1, 1) and is_active and is_current:
                return "claim"
            case "in_flight", "succeeded", None if counts == (0, 0, 0):
                return "success"
            case "in_flight", "pending", None if counts == (1, -1, -1):
                return "release"
            case "in_flight", "pending", None if counts == (1, 0, 0):
                return "crash, retried"
            case "in_flight", "pending", None if counts == (0, 0, 0):
                return "failure, retried"
            case "in_flight", "failed", "attempts_exhausted" if counts == (1, 0, 0):
                return "crash, final"
            case "in_flight", "failed", "attempts_exhausted" if counts == (0, 0, 0):
                return "failure, final"
            case "in_flight", "failed", "gone" if counts == (0, 0, 0):
                return "gone"
            case "pending", "failed", "endpoint_disabled" if counts == (1, 0, 0) and not is_current:
                return "stop"
            case "failed", "pending", None if (
                counts[:2] == (1, 0) and self.budget_after == 0 and is_active and is_current
            ):
                return "replay"
        raise AssertionError(f"This is not allowed: {self}")


class Stress:
    def __init__(self, world: QueueWorld) -> None:
        self.world = world
        self.database = Database(world.sessions, 5)
        self.endpoints = EndpointService(
            self.database,
            world.clock,
            world.cipher,
            UrlPolicy(frozenset({443}), frozenset()),
            max_active=100,
        )
        self.replays = ReplayService(self.database, world.clock, batch_size=7, call_limit=20)
        self.owners: dict[UUID, UUID] = {}
        # The random phase is over.
        self.enough = asyncio.Event()
        # Everything is enabled again, and workers only succeed.
        self.calm = asyncio.Event()
        # What the callers were told, to compare with what is stored.
        self.told: Counter[str] = Counter()
        # Accepted events with the number of their deliveries.
        self.accepted: dict[UUID, int] = {}

    def queue(self) -> DeliveryQueue:
        return self.world.queue(
            policy=retry_policy(max_attempts=MAX_ATTEMPTS, base_seconds=0.01, factor=1),
            lease_seconds=LEASE_SECONDS,
            limits=LIMITS,
        )

    async def work(self, chance: random.Random) -> None:
        """A worker that succeeds, fails, crashes, gives back and is late. Once it is calm, it only
        succeeds, and ends when nothing is left."""
        queue = self.queue()
        async with asyncio.TaskGroup() as tasks:
            while True:
                if chance.random() < 0.3 or self.calm.is_set():
                    swept = await queue.sweep()
                    self.told["stop"] += len(swept.stopped)
                for item in await queue.claim(chance.randint(1, 6)) or []:
                    actions = ["success", "failure", "gone", "crash", "release", "late"]
                    (action,) = chance.choices(actions, [15, 35, 5, 15, 10, 20])
                    if self.calm.is_set():
                        action = "success"
                    fails = action == "failure" or (action == "late" and chance.random() < 0.5)
                    tasks.create_task(self.handle(queue, item.claim, action, fails))
                await asyncio.sleep(chance.uniform(0, 0.01))
                if self.calm.is_set() and await self.is_finished():
                    return

    async def handle(self, queue: DeliveryQueue, claim: Claim, action: str, fails: bool) -> None:
        match action:
            case "crash":
                return
            case "release":
                released = await queue.release(claim)
                self.told["release"] += released
                return
            case "late":
                # Past the lease, so that sweepers, new claims and this result all race.
                await asyncio.sleep(LEASE_SECONDS * 1.3)
        status_code = 410 if action == "gone" else 500 if fails else 200
        error_type = None if status_code == 200 else ErrorType.HTTP_STATUS
        if await queue.record(claim, status_code=status_code, error_type=error_type, duration_ms=1):
            self.told["success"] += status_code == 200
        else:
            self.told["dropped"] += 1

    async def accept(self, chance: random.Random) -> None:
        events = EventService(self.database, self.world.clock)
        for number in itertools.count():
            if self.enough.is_set():
                return
            customer_id = chance.choice(list(self.owners.values()))
            event = await events.accept(customer_id, f"stress-{number}", b"{}")
            self.accepted[event.id] = event.delivery_count
            await asyncio.sleep(chance.uniform(0, 0.1))

    async def switch(self, chance: random.Random) -> None:
        while not self.enough.is_set():
            endpoint_id, customer_id = chance.choice(list(self.owners.items()))
            if chance.random() < 0.5:
                await self.endpoints.disable(customer_id, endpoint_id)
                self.told["disable"] += 1
            else:
                await self.endpoints.enable(customer_id, endpoint_id)
            await asyncio.sleep(chance.uniform(0, 0.06))

    async def replay_one(self, chance: random.Random) -> None:
        while not self.enough.is_set():
            async with self.world.sessions() as session:
                rows = (await session.execute(select(Delivery.id, Delivery.customer_id))).all()
                failed = (
                    await session.execute(
                        select(Delivery.id, Delivery.customer_id).where(Delivery.status == "failed")
                    )
                ).all()
            # Mostly one that is failed, or was a moment ago.
            delivery_id, customer_id = chance.choice(
                failed if failed and chance.random() < 0.8 else rows
            )
            try:
                await self.replays.replay(customer_id, delivery_id)
                self.told["replay"] += 1
            except (DeliveryNotFailedError, EndpointDisabledError) as error:
                self.told[type(error).__name__] += 1
            await asyncio.sleep(chance.uniform(0, 0.01))

    async def replay_all(self, chance: random.Random) -> None:
        while not self.enough.is_set():
            endpoint_id, customer_id = chance.choice(list(self.owners.items()))
            try:
                done = await self.replays.replay_failed(
                    customer_id, endpoint_id, chance.choice([None, None, "endpoint_disabled"])
                )
                self.told["replay"] += done.replayed
                self.told["bulk"] += done.replayed > 0
            except EndpointDisabledError:
                pass
            await asyncio.sleep(chance.uniform(0, 0.06))

    async def read_changes(self) -> list[Change]:
        query = text(
            "SELECT delivery_id, before, after, reason, fence, total, budget, budget_after,"
            " generation, endpoint_generation, endpoint_status FROM changes ORDER BY number"
        )
        async with self.world.sessions() as session:
            return [Change(*row) for row in await session.execute(query)]

    async def read_claims(self) -> list[tuple[int, int]]:
        """What was in flight after each claim, for its endpoint and for its customer."""
        query = text("SELECT by_endpoint, by_customer FROM claims")
        async with self.world.sessions() as session:
            return [(row[0], row[1]) for row in await session.execute(query)]

    async def watch(self, _: random.Random) -> None:
        """End the random phase once everything has really happened."""
        while not self.enough.is_set():
            await asyncio.sleep(0.2)
            names = Counter(change.name() for change in await self.read_changes())
            claims = await self.read_claims()
            if (
                len(self.accepted) >= EVENTS
                and all(names[name] >= OFTEN for name in CHANGES)
                and all(self.told[name] >= OFTEN for name in ANSWERS)
                and sum(by_endpoint >= LIMITS.endpoint for by_endpoint, _ in claims) >= OFTEN
                and sum(by_customer >= LIMITS.customer for _, by_customer in claims) >= OFTEN
            ):
                self.enough.set()

    async def is_finished(self) -> bool:
        async with self.world.sessions() as session:
            unfinished = select(Delivery.id).where(Delivery.status != "succeeded").limit(1)
            return await session.scalar(unfinished) is None

    async def calm_down(self) -> None:
        """Enable everything and replay until nothing is failed or being stopped any more."""
        self.calm.set()
        for endpoint_id, customer_id in self.owners.items():
            await self.endpoints.enable(customer_id, endpoint_id)
        while not await self.is_finished():
            for endpoint_id, customer_id in self.owners.items():
                done = await self.replays.replay_failed(customer_id, endpoint_id, None)
                self.told["replay"] += done.replayed
            await asyncio.sleep(0.02)


async def test_random_work_keeps_the_tables_consistent(own_database: DatabaseSettings) -> None:
    chance = random.Random(SEED)
    async with queue_world(own_database, SystemClock()) as world:
        stress = Stress(world)
        for _ in range(CUSTOMERS):
            customer_id = await world.customer()
            for _ in range(ENDPOINTS):
                endpoint_id = await world.endpoint(customer_id)
                stress.owners[endpoint_id] = customer_id
                await world.deliveries(endpoint_id, BACKLOG)
        async with world.sessions.begin() as session:
            connection = await session.connection()
            for statement in (*CHANGE_LOG, *LIMIT_LOG):
                await connection.exec_driver_sql(statement)

        def source() -> random.Random:
            return random.Random(chance.random())

        # A deadlock or any other error in one of these ends the test.
        async with asyncio.timeout(60), asyncio.TaskGroup() as workers:
            for _ in range(WORKERS):
                workers.create_task(stress.work(source()))
            async with asyncio.TaskGroup() as others:
                for task in (
                    stress.accept,
                    stress.switch,
                    stress.replay_one,
                    stress.replay_all,
                    stress.watch,
                ):
                    others.create_task(task(source()))
            await stress.calm_down()

        async with world.sessions() as session:
            deliveries = (await session.scalars(select(Delivery))).all()
            attempts = (
                await session.scalars(select(Attempt).order_by(Attempt.attempt_number))
            ).all()
            deadlocks = await session.scalar(
                text("SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()")
            )
        changes = await stress.read_changes()
        claims = await stress.read_claims()
    assert deadlocks == 0
    # The limits held after every single claim, and both were reached.
    assert max(by_endpoint for by_endpoint, _ in claims) == LIMITS.endpoint
    assert max(by_customer for _, by_customer in claims) == LIMITS.customer
    names = Counter(change.name() for change in changes)
    # Whoever caused a change was told so, exactly once.
    for name in ("success", "release", "stop", "replay"):
        assert stress.told[name] == names[name], name

    # No accepted event is lost, and everything has arrived in the end.
    stored = Counter(delivery.event_id for delivery in deliveries)
    assert all(stored[event_id] == count for event_id, count in stress.accepted.items())
    expected = CUSTOMERS * ENDPOINTS * BACKLOG + sum(stress.accepted.values())
    assert len(deliveries) == expected
    assert {delivery.status for delivery in deliveries} == {"succeeded"}
    for delivery in deliveries:
        own = [attempt for attempt in attempts if attempt.delivery_id == delivery.id]
        history = [change for change in changes if change.delivery_id == delivery.id]
        steps = [change.name() for change in history]
        outcomes = Counter(attempt.outcome for attempt in own)
        count = Counter(steps)
        assert [attempt.attempt_number for attempt in own] == list(range(1, len(own) + 1))
        assert delivery.attempts_total == len(own) == count["claim"] - count["release"]
        assert outcomes["in_progress"] == 0
        assert outcomes["succeeded"] == count["success"] == 1
        assert outcomes["crashed"] == count["crash, retried"] + count["crash, final"]
        assert outcomes["failed"] == (
            count["failure, retried"] + count["failure, final"] + count["gone"]
        )
        last_replay = max((n for n, step in enumerate(steps, 1) if step == "replay"), default=0)
        since = Counter(steps[last_replay:])
        assert delivery.attempts_in_budget == since["claim"] - since["release"] <= MAX_ATTEMPTS
        assert delivery.fence == sum(change.fence for change in history)
