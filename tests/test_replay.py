"""Replaying one failed delivery, and all of an endpoint."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from uuid import uuid4

import httpx
import pytest
from conftest import create_customer
from queue_world import claim_one, retry_policy, sweep
from service_world import Service, fail, running_service
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.database import Database
from webhook_relay.errors import DatabaseUnavailableError
from webhook_relay.ids import IdPrefix, format_id
from webhook_relay.models import Delivery, Endpoint, ErrorType
from webhook_relay.repositories.queue import STOP_BATCH
from webhook_relay.services import replay as replay_service
from webhook_relay.settings import DatabaseSettings

BATCH = 5
PER_CALL = 12
REASONS = ("attempts_exhausted", "secret_error", "gone", "endpoint_disabled")


@pytest.fixture
async def service(own_database: DatabaseSettings) -> AsyncIterator[Service]:
    async with running_service(
        own_database, replay_batch_size=BATCH, replay_call_limit=PER_CALL
    ) as service:
        yield service


def code(response: httpx.Response) -> tuple[int, str]:
    return response.status_code, response.json()["error"]["code"]


def result(response: httpx.Response) -> tuple[int, int, bool]:
    body = response.json()
    assert set(body) == {"replayed", "has_more"}
    return response.status_code, body["replayed"], body["has_more"]


async def test_replay_delivers_with_a_fresh_budget_and_the_old_attempts(service: Service) -> None:
    world = service.world
    endpoint_id = await service.endpoint()
    (delivery_id,) = await world.deliveries(endpoint_id)
    queue = world.queue(policy=retry_policy(max_attempts=2, factor=1))
    for _ in range(2):
        assert await fail(queue, (await claim_one(queue)).claim)
        service.clock.advance(10)
    before = await world.delivery(delivery_id)
    assert (before.status, before.fence) == ("failed", 2)

    response = await service.replay(delivery_id)
    assert response.status_code == 202
    now = service.clock.now()
    assert response.json() == {
        "id": format_id(IdPrefix.DELIVERY, delivery_id),
        "event_id": format_id(IdPrefix.EVENT, before.event_id),
        "endpoint_id": format_id(IdPrefix.ENDPOINT, endpoint_id),
        "status": "pending",
        "failure_reason": None,
        "next_attempt_at": now.isoformat().replace("+00:00", "Z"),
        "created_at": before.created_at.isoformat().replace("+00:00", "Z"),
        "updated_at": now.isoformat().replace("+00:00", "Z"),
        "completed_at": None,
    }
    row = await world.delivery(delivery_id)
    assert (row.fence, row.attempts_total, row.attempts_in_budget) == (3, 2, 0)

    # The first of two new attempts fails, the second one succeeds.
    third = (await claim_one(queue)).claim
    assert (third.attempt_number, third.attempt_in_budget) == (3, 1)
    assert await fail(queue, third)
    service.clock.advance(10)
    fourth = (await claim_one(queue)).claim
    assert await queue.record(fourth, status_code=200, error_type=None, duration_ms=1)
    details = await service.client.get(
        f"/v1/deliveries/{response.json()['id']}", headers=service.customer.auth
    )
    assert details.json()["status"] == "succeeded"
    assert [(item["number"], item["outcome"]) for item in details.json()["attempts"]] == [
        (1, "failed"),
        (2, "failed"),
        (3, "failed"),
        (4, "succeeded"),
    ]


async def test_two_replays_at_once(service: Service) -> None:
    """One wins, the other gets 409. Repeated, because a race can be lucky."""
    endpoint_id = await service.endpoint()
    for delivery_id in await service.failed(endpoint_id, 10):
        both = await asyncio.gather(*(service.replay(delivery_id) for _ in range(2)))
        assert sorted(response.status_code for response in both) == [202, 409]
        (refused,) = [response for response in both if response.status_code == 409]
        assert code(refused) == (409, "delivery_not_failed")
        assert (await service.world.delivery(delivery_id)).fence == 1


async def test_only_failed_deliveries_can_be_replayed(service: Service) -> None:
    world, queue = service.world, service.world.queue()
    endpoint_id = await service.endpoint()
    ids = await world.deliveries(endpoint_id, 3)
    first, _ = await queue.claim(2) or []
    assert await queue.record(first.claim, status_code=200, error_type=None, duration_ms=1)
    rows = [await world.rows(delivery_id) for delivery_id in ids]
    assert [row[0]["status"] for row in rows] == ["succeeded", "in_flight", "pending"]
    for delivery_id in ids:
        assert code(await service.replay(delivery_id)) == (409, "delivery_not_failed")
    assert [await world.rows(delivery_id) for delivery_id in ids] == rows


async def test_replay_needs_an_active_endpoint(service: Service) -> None:
    world, queue = service.world, service.world.queue()
    endpoint_id = await service.endpoint()
    (delivery_id,) = await world.deliveries(endpoint_id)
    await service.set_status(endpoint_id, "disabled")
    await sweep(queue)
    before = await world.rows(delivery_id)
    assert code(await service.replay(delivery_id)) == (409, "endpoint_disabled")
    assert code(await service.replay_failed(endpoint_id)) == (409, "endpoint_disabled")
    assert await world.rows(delivery_id) == before

    await service.set_status(endpoint_id, "active")
    assert (await service.replay(delivery_id)).status_code == 202
    # The replay belongs to the new generation, so it is claimed and not stopped.
    assert (await queue.sweep()).stopped == []
    assert (await claim_one(queue)).claim.delivery_id == delivery_id


async def test_repaired_secret_is_delivered_by_a_replay(service: Service) -> None:
    world, queue = service.world, service.world.queue()
    endpoint_id = await service.endpoint()
    (delivery_id,) = await world.deliveries(endpoint_id)
    claim = (await claim_one(queue)).claim
    assert await queue.record(
        claim, status_code=None, error_type=ErrorType.SECRET_ERROR, duration_ms=0
    )
    service.clock.advance(7 * 86_400)
    assert await queue.claim(1) is None
    repaired = world.cipher.encrypt(b"n" * 32, endpoint_id)
    async with world.sessions.begin() as session:
        await session.execute(
            update(Endpoint)
            .where(Endpoint.id == endpoint_id)
            .values(secret_ciphertext=repaired.ciphertext)
        )
    assert (await service.replay(delivery_id)).status_code == 202
    again = await claim_one(queue)
    assert world.cipher.decrypt(again.secret, endpoint_id) == b"n" * 32
    assert await queue.record(again.claim, status_code=200, error_type=None, duration_ms=1)
    assert (await world.delivery(delivery_id)).status == "succeeded"


async def test_bulk_replay_in_batches_and_calls(service: Service) -> None:
    """More than one batch and more than one call. The oldest are replayed first."""
    endpoint_id = await service.endpoint()
    ids = await service.failed(endpoint_id, 2 * PER_CALL + 3)
    for expected in ((202, PER_CALL, True), (202, PER_CALL, True), (202, 3, False)):
        assert result(await service.replay_failed(endpoint_id)) == expected
        done = await service.count(endpoint_id=endpoint_id, status="pending")
        assert (await service.world.delivery(ids[done - 1])).status == "pending"
        assert done == len(ids) or (await service.world.delivery(ids[done])).status == "failed"
    assert result(await service.replay_failed(endpoint_id)) == (202, 0, False)
    row = await service.world.delivery(ids[0])
    assert (row.fence, row.attempts_in_budget, row.next_attempt_at) == (1, 0, service.clock.now())


@pytest.mark.parametrize("count", [0, BATCH - 1, BATCH, PER_CALL])
async def test_has_more_is_exact_at_the_edges(service: Service, count: int) -> None:
    endpoint_id = await service.endpoint()
    await service.failed(endpoint_id, count)
    assert result(await service.replay_failed(endpoint_id)) == (202, count, False)


@pytest.mark.parametrize("reason", REASONS)
async def test_filter_by_reason(service: Service, reason: str) -> None:
    endpoint_id = await service.endpoint()
    ids = {item: await service.failed(endpoint_id, 7, item) for item in REASONS}
    assert result(await service.replay_failed(endpoint_id, reason)) == (202, 7, False)
    for other, group in ids.items():
        expected = "pending" if other == reason else "failed"
        assert {(await service.world.delivery(item)).status for item in group} == {expected}


async def test_bodies_of_a_bulk_replay(service: Service) -> None:
    endpoint_id = await service.endpoint()
    path = f"/v1/endpoints/{format_id(IdPrefix.ENDPOINT, endpoint_id)}/replay-failed"

    async def send(content: str) -> httpx.Response:
        headers = {**service.customer.auth, "Content-Type": "application/json"}
        return await service.client.post(path, content=content, headers=headers)

    for everything in ("", "{}", '{"failure_reason": null}', "null"):
        await service.failed(endpoint_id)
        assert result(await send(everything)) == (202, 1, False)
    await service.failed(endpoint_id)
    for unknown in ("", "GONE", "gone ", "other"):
        response = await send(f'{{"failure_reason": "{unknown}"}}')
        assert code(response) == (400, "invalid_failure_reason")
    for wrong in ("[]", "{", '{"failure_reason": 1}', '{"reason": "gone"}'):
        assert code(await send(wrong)) == (422, "invalid_request")
    assert await service.count(status="failed") == 1


async def test_others_are_not_touched(service: Service) -> None:
    world = service.world
    stranger = await create_customer(world.sessions)
    mine, neighbour = await service.endpoint(), await service.endpoint()
    foreign = await world.endpoint(stranger.id)
    (own,) = await service.failed(mine)
    others = [*await service.failed(neighbour), *await service.failed(foreign)]
    before = [await world.rows(item) for item in others]
    assert result(await service.replay_failed(mine)) == (202, 1, False)
    assert code(await service.replay_failed(foreign)) == (404, "not_found")
    assert code(await service.replay_failed(uuid4())) == (404, "not_found")
    assert code(await service.replay(others[1])) == (404, "not_found")
    assert code(await service.replay(uuid4())) == (404, "not_found")
    assert code(await service.replay(own, stranger)) == (404, "not_found")
    for path in ("/v1/deliveries/nonsense/replay", "/v1/endpoints/nonsense/replay-failed"):
        response = await service.client.post(path, headers=service.customer.auth)
        assert code(response) == (404, "not_found")
    assert [await world.rows(item) for item in others] == before


async def test_two_bulk_replays_at_once(service: Service) -> None:
    endpoint_id = await service.endpoint()
    ids = await service.failed(endpoint_id, 2 * PER_CALL - 1)
    both = await asyncio.gather(*(service.replay_failed(endpoint_id) for _ in range(2)))
    assert sum(result(response)[1] for response in both) == len(ids)
    assert await service.count(status="pending", fence=1) == len(ids)
    assert result(await service.replay_failed(endpoint_id)) == (202, 0, False)


type Hook = Callable[[int], Awaitable[None]]


def before_each_batch(monkeypatch: pytest.MonkeyPatch, hook: Hook) -> None:
    """Call the hook with the number of the batch, before its transaction starts."""
    real, calls = replay_service.ReplayService._replay_batch, 0

    async def replay_batch(self: replay_service.ReplayService, *args: object) -> object:
        nonlocal calls
        calls += 1
        await hook(calls)
        # The arguments are only passed on.
        return await real(self, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(replay_service.ReplayService, "_replay_batch", replay_batch)


async def test_disable_partway_ends_the_call(
    service: Service, monkeypatch: pytest.MonkeyPatch
) -> None:
    endpoint_id = await service.endpoint()
    await service.failed(endpoint_id, 2 * BATCH)

    async def disable(batch: int) -> None:
        if batch == 2:
            await service.set_status(endpoint_id, "disabled")

    before_each_batch(monkeypatch, disable)
    assert result(await service.replay_failed(endpoint_id)) == (202, BATCH, True)
    assert await service.count(status="failed") == BATCH
    # Those that were replayed are waiting again, so the disable stops them.
    assert len((await service.world.queue().sweep()).stopped) == BATCH


async def test_a_delivery_that_fails_again_is_replayed_only_once(
    service: Service, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A worker is faster than the call, and the receiver is still broken."""
    endpoint_id = await service.endpoint()
    ids = await service.failed(endpoint_id, 2 * BATCH)
    queue = service.world.queue(policy=retry_policy(max_attempts=1))

    async def work(_: int) -> None:
        service.clock.advance(0.001)
        for item in await queue.claim(100) or []:
            assert await fail(queue, item.claim)

    before_each_batch(monkeypatch, work)
    assert result(await service.replay_failed(endpoint_id)) == (202, len(ids), False)
    assert {(await service.world.delivery(item)).attempts_total for item in ids} == {1}
    assert await service.count(status="failed", fence=2) == len(ids)
    # The next call may replay them again.
    assert result(await service.replay_failed(endpoint_id)) == (202, len(ids), False)


async def test_a_slow_call_ends_early(service: Service, monkeypatch: pytest.MonkeyPatch) -> None:
    endpoint_id = await service.endpoint()
    await service.failed(endpoint_id, PER_CALL)

    async def take_time(batch: int) -> None:
        service.clock.advance(6 if batch > 1 else 4)

    before_each_batch(monkeypatch, take_time)
    # The second batch starts after 4 seconds and ends after 10.
    assert result(await service.replay_failed(endpoint_id)) == (202, 2 * BATCH, True)
    assert result(await service.replay_failed(endpoint_id)) == (202, PER_CALL - 2 * BATCH, False)


async def test_postgres_fails_partway(service: Service, monkeypatch: pytest.MonkeyPatch) -> None:
    endpoint_id = await service.endpoint()
    await service.failed(endpoint_id, 2 * BATCH)

    async def break_down(batch: int) -> None:
        if batch == 2:
            raise DatabaseUnavailableError("test")

    before_each_batch(monkeypatch, break_down)
    assert code(await service.replay_failed(endpoint_id)) == (503, "service_unavailable")
    assert await service.count(status="pending") == BATCH
    assert result(await service.replay_failed(endpoint_id)) == (202, BATCH, False)


async def test_failed_batch_is_rolled_back(
    service: Service, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The error comes after the update, in the transaction of the second batch."""
    endpoint_id = await service.endpoint()
    await service.failed(endpoint_id, 2 * BATCH)
    real, calls = Database.transaction, 0

    async def transaction[T](self: Database, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        nonlocal calls
        calls += 1

        async def work_and_break(session: AsyncSession) -> T:
            done = await work(session)
            if calls == 3:  # the first one checks the API key
                await session.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))
            return done

        return await real(self, work_and_break)

    with monkeypatch.context() as patch:
        patch.setattr(Database, "transaction", transaction)
        assert code(await service.replay_failed(endpoint_id)) == (503, "service_unavailable")
    assert await service.count(status="pending") == BATCH
    assert result(await service.replay_failed(endpoint_id)) == (202, BATCH, False)


async def test_after_disabling_and_enabling_everything_can_be_replayed(service: Service) -> None:
    """Called while deliveries are still being stopped, it says that there is more to come."""
    world, queue = service.world, service.world.queue()
    endpoint_id = await service.endpoint()
    ids = await world.deliveries(endpoint_id, PER_CALL + 3)
    await service.set_status(endpoint_id, "disabled")
    await service.set_status(endpoint_id, "active")
    assert result(await service.replay_failed(endpoint_id)) == (202, 0, True)
    assert result(await service.replay_failed(endpoint_id, "endpoint_disabled")) == (202, 0, True)
    # These have other reasons, so nothing that is still being stopped will match.
    assert result(await service.replay_failed(endpoint_id, "gone")) == (202, 0, False)

    assert len(ids) < STOP_BATCH
    await sweep(queue)
    assert result(await service.replay_failed(endpoint_id)) == (202, PER_CALL, True)
    assert result(await service.replay_failed(endpoint_id)) == (202, 3, False)
    claimed = await queue.claim(100) or []
    assert {item.claim.delivery_id for item in claimed} == set(ids)


async def test_attempt_that_fails_after_enabling_and_after_a_bulk_replay(service: Service) -> None:
    """It was neither failed nor waiting when the bulk replay said that there was no more."""
    world, queue = service.world, service.world.queue()
    endpoint_id = await service.endpoint()
    late, *waiting = await world.deliveries(endpoint_id, 3)
    claim = (await claim_one(queue)).claim
    assert claim.delivery_id == late
    await service.set_status(endpoint_id, "disabled")
    await sweep(queue)
    await service.set_status(endpoint_id, "active")
    assert result(await service.replay_failed(endpoint_id)) == (202, len(waiting), False)

    assert await fail(queue, claim)
    assert (await queue.sweep()).stopped == [late]
    row = await world.delivery(late)
    assert (row.status, row.failure_reason) == ("failed", "endpoint_disabled")
    assert await service.list_failed() == [late]

    assert result(await service.replay_failed(endpoint_id)) == (202, 1, False)
    claimed = {item.claim.delivery_id: item.claim for item in await queue.claim(10) or []}
    assert set(claimed) == {late, *waiting}
    assert await queue.record(claimed[late], status_code=200, error_type=None, duration_ms=1)
    assert (await world.delivery(late)).status == "succeeded"
    assert [item.outcome for item in await world.attempts(late)] == ["failed", "succeeded"]


async def test_replay_waits_for_an_open_disable(service: Service) -> None:
    endpoint_id = await service.endpoint()
    (delivery_id,) = await service.failed(endpoint_id)
    async with service.world.sessions.begin() as session:
        await session.execute(update(Endpoint).values(status="disabled", generation=1))
        replaying = [
            asyncio.create_task(service.replay(delivery_id)),
            asyncio.create_task(service.replay_failed(endpoint_id)),
        ]
        done, _ = await asyncio.wait(replaying, timeout=0.3)
        assert not done
    assert [code(await task) for task in replaying] == [(409, "endpoint_disabled")] * 2
    async with service.world.sessions() as session:
        assert (await session.get_one(Delivery, delivery_id)).status == "failed"


def test_reasons_are_complete() -> None:
    """A new reason in the CHECK constraint must be known here, too."""
    (check,) = [
        item
        for item in Delivery.__table__.constraints  # type: ignore[attr-defined]
        if item.name == "ck_deliveries_failure_reason"
    ]
    for reason in REASONS:
        assert f"'{reason}'" in str(check.sqltext)
    assert str(check.sqltext).count("'") // 2 == len(REASONS) + 1  # and 'failed'
