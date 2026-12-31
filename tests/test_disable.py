"""Disabling and enabling endpoints: what stops, what may still finish, and the active limit."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from uuid import UUID, uuid4

import httpx
import pytest
from conftest import TestCustomer, api_settings, create_customer, running_client, send_event
from queue_world import (
    LEASE_SECONDS,
    ManualClock,
    QueueWorld,
    claim_one,
    queue_world,
    retry_policy,
    sweep,
)
from sqlalchemy import func, select, text

from webhook_relay.api.app import create_app
from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.models import Delivery, Endpoint, ErrorType
from webhook_relay.repositories import customers, deliveries
from webhook_relay.repositories.queue import STOP_BATCH, Claim
from webhook_relay.services.queue import DeliveryQueue
from webhook_relay.settings import DatabaseSettings

LIMIT = 3


@dataclass(frozen=True)
class Service:
    """The API and the queue of a worker, on the same database and clock."""

    world: QueueWorld
    client: httpx.AsyncClient
    customer: TestCustomer
    clock: ManualClock

    async def set_status(
        self, endpoint_id: UUID, status: str, customer: TestCustomer | None = None
    ) -> httpx.Response:
        return await self.client.patch(
            f"/v1/endpoints/{format_id(IdPrefix.ENDPOINT, endpoint_id)}",
            json={"status": status},
            headers=(customer or self.customer).auth,
        )

    async def endpoint(self, status: str = "active") -> UUID:
        return await self.world.endpoint(self.customer.id, status=status)

    async def accept(self, key: str) -> UUID:
        """Send an event through the API. Returns its only delivery."""
        accepted = await send_event(self.client, self.customer, key)
        event_id = parse_id(IdPrefix.EVENT, accepted.json()["id"])
        async with self.world.sessions() as session:
            return (
                await session.scalars(select(Delivery.id).where(Delivery.event_id == event_id))
            ).one()

    async def count(self, **conditions: object) -> int:
        query = select(func.count()).select_from(Delivery).filter_by(**conditions)
        async with self.world.sessions() as session:
            return (await session.scalars(query)).one()

    async def count_active(self) -> int:
        query = select(func.count()).where(
            Endpoint.customer_id == self.customer.id, Endpoint.status == "active"
        )
        async with self.world.sessions() as session:
            return (await session.scalars(query)).one()


@pytest.fixture
async def service(own_database: DatabaseSettings) -> AsyncIterator[Service]:
    clock = ManualClock()
    app = create_app(api_settings(own_database, max_active_endpoints=LIMIT), clock)
    async with queue_world(own_database, clock) as world, running_client(app) as client:
        yield Service(world, client, await create_customer(world.sessions), clock)


async def fail(queue: DeliveryQueue, claim: Claim) -> bool:
    return await queue.record(
        claim, status_code=500, error_type=ErrorType.HTTP_STATUS, duration_ms=1
    )


async def test_waiting_deliveries_are_stopped(service: Service) -> None:
    """Also one that waits for a retry. Its attempt stays visible."""
    world, queue = service.world, service.world.queue()
    endpoint_id = await service.endpoint()
    (retried,) = await world.deliveries(endpoint_id)
    assert await fail(queue, (await claim_one(queue)).claim)
    (new,) = await world.deliveries(endpoint_id, due_in=60)
    service.clock.advance(1)

    response = await service.set_status(endpoint_id, "disabled")
    assert response.status_code == 200
    assert response.json()["status"] == "disabled"
    swept = await queue.sweep()
    assert (set(swept.stopped), swept.more) == ({retried, new}, False)
    for delivery_id, fence, attempts in ((retried, 2, 1), (new, 1, 0)):
        row = await world.delivery(delivery_id)
        assert (row.status, row.failure_reason) == ("failed", "endpoint_disabled")
        assert (row.next_attempt_at, row.completed_at) == (None, service.clock.now())
        assert (row.fence, row.attempts_total) == (fence, attempts)
        assert len(await world.attempts(delivery_id)) == attempts


async def test_nothing_is_claimed_before_the_batches_have_run(service: Service) -> None:
    count = STOP_BATCH + 7
    endpoint_id = await service.endpoint()
    await service.world.deliveries(endpoint_id, count)
    other = await service.endpoint()
    (healthy,) = await service.world.deliveries(other)
    queue = service.world.queue()
    await service.set_status(endpoint_id, "disabled")
    assert (await claim_one(queue)).claim.delivery_id == healthy
    assert await queue.claim(10) is None

    first, second, third = [await queue.sweep() for _ in range(3)]
    assert [len(item.stopped) for item in (first, second, third)] == [STOP_BATCH, 7, 0]
    assert [item.more for item in (first, second, third)] == [True, False, False]
    assert await service.count(failure_reason="endpoint_disabled") == count
    assert await service.count(endpoint_id=other, status="in_flight") == 1


async def test_enabled_before_the_batches_are_done(service: Service) -> None:
    """New events are delivered at once. The old ones are stopped, and none of them is claimed."""
    endpoint_id = await service.endpoint()
    old = await service.world.deliveries(endpoint_id, STOP_BATCH + 7)
    queue = service.world.queue()
    await service.set_status(endpoint_id, "disabled")
    assert len((await queue.sweep()).stopped) == STOP_BATCH
    assert (await service.set_status(endpoint_id, "active")).json()["status"] == "active"
    new = await service.accept("after-enabling")

    claimed = await queue.claim(100) or []
    assert [item.claim.delivery_id for item in claimed] == [new]
    assert await queue.claim(100) is None
    assert len((await queue.sweep()).stopped) == 7
    assert await queue.claim(100) is None
    assert await service.count(failure_reason="endpoint_disabled") == len(old)
    assert await service.count(endpoint_id=endpoint_id) == len(old) + 1


@pytest.mark.parametrize("enabled_again", [False, True])
async def test_started_attempt_may_finish(service: Service, enabled_again: bool) -> None:
    world, queue = service.world, service.world.queue()
    endpoint_id = await service.endpoint()
    ids = await world.deliveries(endpoint_id, 4)
    good, bad, released, crashed = [item.claim for item in await queue.claim(4) or []]
    await service.set_status(endpoint_id, "disabled")
    if enabled_again:
        await service.set_status(endpoint_id, "active")
    assert (await queue.sweep()).stopped == []

    assert await queue.record(good, status_code=200, error_type=None, duration_ms=1)
    assert await fail(queue, bad)
    assert await queue.release(released)
    service.clock.advance(LEASE_SECONDS)
    assert [item.delivery_id for item in await sweep(queue)] == [crashed.delivery_id]
    await sweep(queue)
    service.clock.advance(3600)
    assert await queue.claim(10) is None
    states = {item: await world.delivery(item) for item in ids}
    assert states[good.delivery_id].status == "succeeded"
    for claim, attempts in ((bad, 1), (released, 0), (crashed, 1)):
        row = states[claim.delivery_id]
        assert (row.status, row.failure_reason) == ("failed", "endpoint_disabled")
        assert row.attempts_total == len(await world.attempts(claim.delivery_id)) == attempts


async def test_last_attempt_keeps_its_own_reason(service: Service) -> None:
    queue = service.world.queue(policy=retry_policy(max_attempts=1))
    endpoint_id = await service.endpoint()
    (delivery_id,) = await service.world.deliveries(endpoint_id)
    claim = (await claim_one(queue)).claim
    await service.set_status(endpoint_id, "disabled")
    assert await fail(queue, claim)
    assert (await queue.sweep()).stopped == []
    assert (await service.world.delivery(delivery_id)).failure_reason == "attempts_exhausted"


async def test_disable_waits_for_an_open_claim(service: Service) -> None:
    """So whatever is claimed was claimed before the disable returned."""
    endpoint_id = await service.endpoint()
    async with service.world.sessions.begin() as session:
        await session.execute(
            text("SELECT 1 FROM endpoints WHERE id = :id FOR NO KEY UPDATE"), {"id": endpoint_id}
        )
        disabling = asyncio.create_task(service.set_status(endpoint_id, "disabled"))
        done, _ = await asyncio.wait({disabling}, timeout=0.3)
        assert not done
    assert (await disabling).json()["status"] == "disabled"


@pytest.mark.parametrize("enabled_again", [False, True])
async def test_event_accepted_during_the_disable(service: Service, enabled_again: bool) -> None:
    """Its transaction saw an active endpoint and commits after the disable."""
    world, queue = service.world, service.world.queue()
    endpoint_id = await service.endpoint()
    event_id, now = uuid4(), service.clock.now()
    async with world.sessions.begin() as session:
        await session.execute(
            text(
                "INSERT INTO events (id, customer_id, idempotency_key, payload, payload_sha256,"
                " created_at) VALUES (:id, :customer_id, 'during', '{}',"
                " decode(repeat('00', 32), 'hex'), now())"
            ),
            {"id": event_id, "customer_id": service.customer.id},
        )
        assert await deliveries.fan_out(session, service.customer.id, event_id, now) == 1
        # Neither change waits for the open event.
        async with asyncio.timeout(1):
            assert (await service.set_status(endpoint_id, "disabled")).status_code == 200
            if enabled_again:
                assert (await service.set_status(endpoint_id, "active")).status_code == 200
        assert (await queue.sweep()).stopped == []
    assert await queue.claim(10) is None
    (delivery_id,) = (await queue.sweep()).stopped
    row = await world.delivery(delivery_id)
    assert (row.event_id, row.failure_reason) == (event_id, "endpoint_disabled")


async def test_repeating_a_change_does_nothing(service: Service) -> None:
    endpoint_id = await service.endpoint()
    for status, generation in (
        ("active", 0),
        ("disabled", 1),
        ("disabled", 1),
        ("active", 1),
        ("active", 1),
        ("disabled", 2),
    ):
        service.clock.advance(1)
        async with service.world.sessions() as session:
            before = await session.get_one(Endpoint, endpoint_id)
        assert (await service.set_status(endpoint_id, status)).json()["status"] == status
        async with service.world.sessions() as session:
            after = await session.get_one(Endpoint, endpoint_id)
        assert after.generation == generation
        assert (after.updated_at == before.updated_at) == (after.status == before.status)


async def test_two_sweepers_stop_each_delivery_once(service: Service) -> None:
    endpoint_id = await service.endpoint()
    ids = await service.world.deliveries(endpoint_id, STOP_BATCH + 50)
    await service.set_status(endpoint_id, "disabled")
    both = [service.world.queue(), service.world.queue()]
    stopped: list[UUID] = []
    for _ in range(3):
        for swept in await asyncio.gather(*(queue.sweep() for queue in both)):
            stopped += swept.stopped
    assert sorted(stopped) == sorted(ids)
    assert await service.count(fence=1, status="failed") == len(ids)


async def test_locked_delivery_is_stopped_later(service: Service) -> None:
    endpoint_id = await service.endpoint()
    first, second = await service.world.deliveries(endpoint_id, 2)
    await service.set_status(endpoint_id, "disabled")
    queue = service.world.queue()
    async with service.world.sessions.begin() as session:
        await session.execute(
            text("SELECT 1 FROM deliveries WHERE id = :id FOR UPDATE"), {"id": first}
        )
        async with asyncio.timeout(1):
            assert (await queue.sweep()).stopped == [second]
    assert (await queue.sweep()).stopped == [first]


async def test_enabling_at_the_limit(service: Service) -> None:
    active = [await service.endpoint() for _ in range(LIMIT)]
    disabled = await service.endpoint("disabled")
    refused = await service.set_status(disabled, "active")
    assert refused.status_code == 409
    assert refused.json()["error"]["code"] == "endpoint_limit_reached"
    # Not a new active endpoint, so the limit does not matter.
    assert (await service.set_status(active[0], "active")).status_code == 200
    await service.set_status(active[0], "disabled")
    assert (await service.set_status(disabled, "active")).status_code == 200


async def test_enables_and_registrations_at_once_end_with_exactly_the_limit(
    service: Service,
) -> None:
    async def register() -> httpx.Response:
        body = {"url": "https://example.com/"}
        return await service.client.post("/v1/endpoints", json=body, headers=service.customer.auth)

    for with_registrations in (False, True, False, True):
        disabled = [await service.endpoint("disabled") for _ in range(8)]
        requests = [service.set_status(endpoint_id, "active") for endpoint_id in disabled]
        if with_registrations:
            requests += [register() for _ in range(4)]
        statuses = [item.status_code for item in await asyncio.gather(*requests)]
        assert sum(status in (200, 201) for status in statuses) == LIMIT
        assert statuses.count(409) == len(requests) - LIMIT
        assert await service.count_active() == LIMIT
        async with service.world.sessions.begin() as session:
            await session.execute(text("UPDATE endpoints SET status = 'disabled'"))


async def test_enabling_waits_for_another_change_of_the_customer(service: Service) -> None:
    """The same race, forced: the last free place is taken but not committed yet."""
    first, second = [await service.endpoint("disabled") for _ in range(2)]
    for _ in range(LIMIT - 1):
        await service.endpoint()
    async with service.world.sessions.begin() as session:
        await customers.lock(session, service.customer.id)
        await session.execute(
            text("UPDATE endpoints SET status = 'active' WHERE id = :id"), {"id": first}
        )
        enabling = asyncio.create_task(service.set_status(second, "active"))
        done, _ = await asyncio.wait({enabling}, timeout=0.3)
        assert not done
    assert (await enabling).status_code == 409
    assert await service.count_active() == LIMIT


async def test_unknown_and_foreign_endpoints_look_the_same(service: Service) -> None:
    endpoint_id = await service.endpoint()
    other = await create_customer(service.world.sessions)
    for status in ("disabled", "active"):
        foreign = await service.set_status(endpoint_id, status, other)
        unknown = await service.set_status(uuid4(), status)
        malformed = await service.client.patch(
            "/v1/endpoints/nonsense", json={"status": status}, headers=service.customer.auth
        )
        assert [foreign.status_code, unknown.status_code, malformed.status_code] == [404] * 3
        assert foreign.json() == unknown.json() == malformed.json()
    assert await service.count_active() == 1


@pytest.mark.parametrize(
    "body",
    [
        "{}",
        '{"status": "paused"}',
        '{"status": null}',
        '{"status": true}',
        '{"status": "active", "url": "https://example.com/"}',
        "[]",
        "{",
        "",
    ],
)
async def test_wrong_bodies(service: Service, body: str) -> None:
    endpoint_id = await service.endpoint()
    response = await service.client.patch(
        f"/v1/endpoints/{format_id(IdPrefix.ENDPOINT, endpoint_id)}",
        content=body,
        headers={**service.customer.auth, "Content-Type": "application/json"},
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_request"
    assert await service.count_active() == 1
