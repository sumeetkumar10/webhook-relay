import asyncio
import logging
import time
from collections.abc import AsyncIterator, Mapping
from uuid import uuid4

import pytest
from postgres_faults import FreezableProxy
from queue_world import ManualClock, QueueWorld, queue_world
from receivers import LocalReceiver, Request, answer, running_receiver
from sqlalchemy import text, update
from worker_world import running_worker, until, until_status, worker_settings

from webhook_relay.clients.webhook import SendResult, WebhookClient
from webhook_relay.clock import SystemClock
from webhook_relay.crypto import SecretCipher
from webhook_relay.errors import DatabaseUnavailableError
from webhook_relay.ids import IdPrefix, format_id
from webhook_relay.models import Endpoint
from webhook_relay.services.delivery_worker import Backoff, DeliveryWorker
from webhook_relay.services.queue import Swept
from webhook_relay.settings import DatabaseSettings
from webhook_relay.signing import sign


@pytest.fixture
async def world(own_database: DatabaseSettings) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, SystemClock()) as world:
        yield world


def url_of(receiver: LocalReceiver) -> str:
    return f"http://127.0.0.1:{receiver.port}/hook"


class Gate:
    """Holds back answers until it is opened."""

    def __init__(self) -> None:
        self.opened = asyncio.Event()

    async def respond(self, request: Request, writer: asyncio.StreamWriter) -> None:
        await self.opened.wait()
        await answer(200)(request, writer)


async def test_signed_delivery_of_the_exact_bytes(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    payload = b'{ "a" :1.0,\n"a":1e2, "n":"Zo\xc3\xab"}'
    async with running_receiver(answer(204)) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id, payload=payload)
        async with running_worker(worker_settings(own_database, world, receiver.port)):
            await until_status(world, delivery_id, "succeeded")
    (request,) = receiver.requests
    row = await world.delivery(delivery_id)
    assert request.body == payload
    assert request.headers["webhook-id"] == format_id(IdPrefix.EVENT, row.event_id)
    (attempt,) = await world.attempts(delivery_id)
    assert (attempt.outcome, attempt.status_code) == ("succeeded", 204)
    timestamp = int(request.headers["webhook-timestamp"])
    assert abs(timestamp - attempt.started_at.timestamp()) < 5
    # The demo receiver and the published example check the signature independently.
    sent_at = attempt.started_at.fromtimestamp(timestamp, tz=attempt.started_at.tzinfo)
    expected = sign(world.secrets[endpoint_id], request.headers["webhook-id"], sent_at, payload)
    assert request.headers["webhook-signature"] == expected["webhook-signature"]


async def test_receiver_that_recovers_gets_the_event(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    async def fail_twice(request: Request, writer: asyncio.StreamWriter) -> None:
        await answer(204 if len(receiver.requests) == 3 else 500)(request, writer)

    async with running_receiver(fail_twice) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id, payload=b'{ "a": 1}')
        async with running_worker(worker_settings(own_database, world, receiver.port)):
            await until_status(world, delivery_id, "succeeded")
    attempts = await world.attempts(delivery_id)
    assert [(attempt.outcome, attempt.status_code) for attempt in attempts] == [
        ("failed", 500),
        ("failed", 500),
        ("succeeded", 204),
    ]
    # The same event, so that the receiver can recognise it.
    assert {request.body for request in receiver.requests} == {b'{ "a": 1}'}
    assert len({request.headers["webhook-id"] for request in receiver.requests}) == 1


async def test_receiver_that_never_recovers_uses_up_the_attempts(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    async with running_receiver(answer(500)) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        settings = worker_settings(own_database, world, receiver.port, max_attempts=3)
        async with running_worker(settings):
            await until_status(world, delivery_id, "failed")
            await asyncio.sleep(0.2)
    row = await world.delivery(delivery_id)
    assert (row.failure_reason, receiver.connections) == ("attempts_exhausted", 3)


async def test_retry_after_of_a_real_response(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    async with running_receiver(answer(429, ["Retry-After: 3600"])) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        async with running_worker(worker_settings(own_database, world, receiver.port)):
            await until(lambda: len(receiver.requests) == 1)
            await until_status(world, delivery_id, "pending")
    row = await world.delivery(delivery_id)
    (attempt,) = await world.attempts(delivery_id)
    assert row.next_attempt_at is not None
    assert attempt.finished_at is not None
    assert (row.next_attempt_at - attempt.finished_at).total_seconds() == 3600


async def test_no_connection_is_held_while_sending(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    """Also shows that no more than 50 deliveries are claimed for 50 send slots."""
    gate = Gate()
    in_flight = text("SELECT count(*) FROM deliveries WHERE status = 'in_flight'")
    others = text(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
        " AND pid <> pg_backend_pid() AND state <> 'idle'"
    )
    async with running_receiver(gate.respond) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        ids = await world.deliveries(endpoint_id, 60)
        settings = worker_settings(
            own_database,
            world,
            receiver.port,
            request_timeout_seconds=15,
            result_timeout_seconds=5,
            lease_seconds=30,
            sweep_interval_seconds=60,
            # The send slots are the limit here.
            max_in_flight_per_endpoint=100,
            max_in_flight_per_customer=100,
        )
        async with running_worker(settings) as running:
            await until(lambda: len(receiver.requests) == 50)
            for _ in range(5):
                assert running.engine.pool.status().count("Current Checked out connections: 0") == 1
                async with world.sessions() as session:
                    assert await session.scalar(in_flight) == 50
                    assert await session.scalar(others) == 0
                await asyncio.sleep(0.05)
            assert len(receiver.requests) == 50
            gate.opened.set()
            for delivery_id in ids:
                await until_status(world, delivery_id, "succeeded")
    assert len(receiver.requests) == 60


async def test_unexpected_error_affects_only_its_delivery(
    world: QueueWorld,
    own_database: DatabaseSettings,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    real_post, failures = WebhookClient.post, 0

    async def post(
        self: WebhookClient, url: str, headers: Mapping[str, str], body: bytes
    ) -> SendResult:
        nonlocal failures
        if body == b'"bad"' and not failures:
            failures += 1
            raise ZeroDivisionError("message-marker")
        return await real_post(self, url, headers, body)

    monkeypatch.setattr(WebhookClient, "post", post)
    async with running_receiver(answer(200)) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (bad,) = await world.deliveries(endpoint_id, payload=b'"bad"')
        good = await world.deliveries(endpoint_id, 5)
        async with running_worker(worker_settings(own_database, world, receiver.port)):
            for delivery_id in good:
                await until_status(world, delivery_id, "succeeded")
            assert (await world.delivery(bad)).status == "in_flight"
            # Its lease expires and the sweeper hands it out again.
            await until_status(world, bad, "succeeded")
    assert [attempt.outcome for attempt in await world.attempts(bad)] == ["crashed", "succeeded"]
    assert "unexpected error" in caplog.text


async def test_result_is_stored_when_postgres_comes_back(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    gate, proxy = Gate(), FreezableProxy(own_database)
    async with running_receiver(gate.respond) as receiver, proxy.run():
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        behind_proxy = own_database.model_copy(
            update={"database_host": "127.0.0.1", "database_port": proxy.port}
        )
        # The first try fails after one second, a later one succeeds.
        settings = worker_settings(
            behind_proxy, world, receiver.port, result_timeout_seconds=5, lease_seconds=10
        )
        async with running_worker(settings):
            await until(lambda: len(receiver.requests) == 1)
            proxy.freeze()
            gate.opened.set()
            await asyncio.sleep(1.5)
            assert (await world.delivery(delivery_id)).status == "in_flight"
            proxy.thaw()
            await until_status(world, delivery_id, "succeeded")
    assert len(receiver.requests) == 1
    assert len(await world.attempts(delivery_id)) == 1


async def test_gives_up_storing_a_result_before_the_lease_ends(
    world: QueueWorld, own_database: DatabaseSettings, caplog: pytest.LogCaptureFixture
) -> None:
    gate, proxy = Gate(), FreezableProxy(own_database)
    async with running_receiver(gate.respond) as receiver, proxy.run():
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        behind_proxy = own_database.model_copy(
            update={"database_host": "127.0.0.1", "database_port": proxy.port}
        )
        async with running_worker(worker_settings(behind_proxy, world, receiver.port)):
            await until(lambda: len(receiver.requests) == 1)
            proxy.freeze()
            gate.opened.set()
            await until(lambda: "gave up storing the result" in caplog.text, 1.5)
            lease_expires_at = (await world.delivery(delivery_id)).lease_expires_at
            assert lease_expires_at is not None
            assert world.clock.now() < lease_expires_at
            proxy.thaw()
            # The price of at least once: the receiver gets it a second time.
            await until_status(world, delivery_id, "succeeded")
    assert len(receiver.requests) == 2
    assert len({request.headers["webhook-id"] for request in receiver.requests}) == 1


class FailureOf:
    """Notices when one method of the queue finds Postgres unavailable.

    The log is not enough: the other loops write the same line, perhaps a moment earlier.
    """

    def __init__(self, method: str) -> None:
        self.seen = asyncio.Event()
        self._method = method

    def watch(self, worker: DeliveryWorker) -> None:
        real = getattr(worker._queue, self._method)

        async def watched(*args: object, **kwargs: object) -> object:
            try:
                return await real(*args, **kwargs)
            except DatabaseUnavailableError:
                self.seen.set()
                raise

        setattr(worker._queue, self._method, watched)


async def test_lost_answer_to_the_commit_of_a_result_is_harmless(
    world: QueueWorld, own_database: DatabaseSettings, caplog: pytest.LogCaptureFixture
) -> None:
    proxy = FreezableProxy(own_database)
    proxy.freeze_at_commit_after = b"UPDATE attempts\n    SET outcome = $"
    async with running_receiver(answer(200)) as receiver, proxy.run():
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        behind_proxy = own_database.model_copy(
            update={"database_host": "127.0.0.1", "database_port": proxy.port}
        )
        settings = worker_settings(
            behind_proxy, world, receiver.port, result_timeout_seconds=5, lease_seconds=10
        )
        record = FailureOf("record")
        async with running_worker(settings, prepare=record.watch), asyncio.timeout(10):
            await until_status(world, delivery_id, "succeeded")
            before = await world.rows(delivery_id)
            # Only thaw after the worker has given up waiting for the answer.
            await record.seen.wait()
            proxy.freeze_at_commit_after = None
            proxy.thaw()
            await until(lambda: "dropped a late or repeated result" in caplog.text)
    assert await world.rows(delivery_id) == before
    assert len(receiver.requests) == 1


async def test_lost_answer_to_the_commit_of_a_claim_uses_up_an_attempt(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    """The worker does not know that it holds the delivery, so only the lease can free it."""
    proxy = FreezableProxy(own_database)
    proxy.freeze_at_commit_after = b"INSERT INTO attempts"
    async with running_receiver(answer(200)) as receiver, proxy.run():
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        behind_proxy = own_database.model_copy(
            update={"database_host": "127.0.0.1", "database_port": proxy.port}
        )
        settings = worker_settings(behind_proxy, world, receiver.port)
        claim = FailureOf("claim")
        async with running_worker(settings, prepare=claim.watch), asyncio.timeout(15):
            await until_status(world, delivery_id, "in_flight")
            await claim.seen.wait()
            proxy.freeze_at_commit_after = None
            proxy.thaw()
            await until_status(world, delivery_id, "succeeded")
    outcomes = [attempt.outcome for attempt in await world.attempts(delivery_id)]
    assert outcomes == ["crashed", "succeeded"]
    assert len(receiver.requests) == 1


async def test_worker_survives_an_outage_while_claiming(
    world: QueueWorld, own_database: DatabaseSettings, caplog: pytest.LogCaptureFixture
) -> None:
    proxy = FreezableProxy(own_database)
    proxy.freeze()
    async with running_receiver(answer(200)) as receiver, proxy.run():
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        behind_proxy = own_database.model_copy(
            update={"database_host": "127.0.0.1", "database_port": proxy.port}
        )
        async with running_worker(worker_settings(behind_proxy, world, receiver.port)):
            await until(lambda: caplog.text.count("Postgres is not available") >= 2)
            proxy.thaw()
            await until_status(world, delivery_id, "succeeded")


async def test_error_while_claiming_does_not_end_the_loop(
    world: QueueWorld,
    own_database: DatabaseSettings,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with world.sessions.begin() as session:
        await session.execute(text("ALTER TABLE customers RENAME TO hidden"))
    async with (
        running_receiver(answer(200)) as receiver,
        running_worker(worker_settings(own_database, world, receiver.port)),
    ):
        await until(lambda: "Claiming failed" in caplog.text)
        async with world.sessions.begin() as session:
            await session.execute(text("ALTER TABLE hidden RENAME TO customers"))
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        await until_status(world, delivery_id, "succeeded")


async def test_damaged_secret_fails_at_once(
    world: QueueWorld, own_database: DatabaseSettings, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    async with running_receiver(answer(200)) as receiver:
        customer_id = await world.customer()
        damaged = await world.endpoint(customer_id, url_of(receiver))
        healthy = await world.endpoint(customer_id, url_of(receiver))
        copied = world.cipher.encrypt(world.secrets[healthy], healthy).ciphertext
        async with world.sessions.begin() as session:
            await session.execute(
                update(Endpoint).where(Endpoint.id == damaged).values(secret_ciphertext=copied)
            )
        (bad,) = await world.deliveries(damaged)
        (good,) = await world.deliveries(healthy)
        async with running_worker(worker_settings(own_database, world, receiver.port)):
            await until_status(world, bad, "failed")
            await until_status(world, good, "succeeded")
            await asyncio.sleep(0.3)
    row = await world.delivery(bad)
    assert (row.failure_reason, row.attempts_total) == ("secret_error", 1)
    (attempt,) = await world.attempts(bad)
    assert (attempt.outcome, attempt.error_type) == ("failed", "secret_error")
    assert len(receiver.requests) == 1
    assert "signing secret cannot be decrypted" in caplog.text
    for value in (copied.hex(), repr(copied), world.secrets[healthy].hex()):
        assert value not in caplog.text


async def test_other_key_waits_for_the_right_worker(
    world: QueueWorld, own_database: DatabaseSettings, caplog: pytest.LogCaptureFixture
) -> None:
    other_key = b"o" * 32
    async with running_receiver(answer(200)) as receiver:
        endpoint_id = await world.endpoint(
            await world.customer(), url_of(receiver), cipher=SecretCipher(other_key)
        )
        ids = await world.deliveries(endpoint_id, 20)
        before = [await world.rows(delivery_id) for delivery_id in ids]
        settings = worker_settings(own_database, world, receiver.port)
        async with running_worker(settings):
            await until(lambda: "another encryption key" in caplog.text)
            await asyncio.sleep(0.5)  # about ten more sweeps
        assert [await world.rows(delivery_id) for delivery_id in ids] == before
        assert caplog.text.count("another encryption key") == 1
        assert "1 endpoints have waiting deliveries" in caplog.text

        world.key = other_key
        async with running_worker(worker_settings(own_database, world, receiver.port)):
            for delivery_id in ids:
                await until_status(world, delivery_id, "succeeded")


async def test_nothing_is_sent_when_too_little_of_the_lease_is_left(
    own_database: DatabaseSettings,
) -> None:
    """As if the worker was frozen between claiming and sending."""
    clock = ManualClock()

    def freeze_after_claiming(worker: DeliveryWorker) -> None:
        claim = worker._queue.claim

        async def slow_claim(limit: int) -> object:
            claimed = await claim(limit)
            if claimed:
                # 2 of 3.2 seconds are needed, so 1.2 seconds are too many.
                clock.advance(1.2)
            return claimed

        worker._queue.claim = slow_claim  # type: ignore[assignment,method-assign]

    async with queue_world(own_database, clock) as world, running_receiver(answer()) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        settings = worker_settings(own_database, world, receiver.port)
        async with running_worker(settings, clock, freeze_after_claiming):
            async with asyncio.timeout(10):
                while (await world.delivery(delivery_id)).fence < 4:  # noqa: ASYNC110
                    await asyncio.sleep(0.01)
        row = await world.delivery(delivery_id)
        assert (row.status, row.attempts_total) == ("pending", 0)
    assert receiver.connections == 0


async def test_stop_finishes_what_was_sent_and_releases_the_rest(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    gate = Gate()

    def stop_during_the_second_claim(worker: DeliveryWorker) -> None:
        claim, calls = worker._queue.claim, 0

        async def claim_and_stop(limit: int) -> object:
            nonlocal calls
            claimed = await claim(limit)
            calls += 1
            if calls == 2:
                await until(lambda: len(receiver.requests) == 3)
                worker.stop()
            return claimed

        worker._queue.claim = claim_and_stop  # type: ignore[assignment,method-assign]

    async with running_receiver(gate.respond) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        ids = await world.deliveries(endpoint_id, 9)
        settings = worker_settings(
            own_database, world, receiver.port, claim_batch_size=3, max_in_flight_per_endpoint=6
        )
        async with running_worker(settings, prepare=stop_during_the_second_claim) as running:
            await until(running.worker._stopping.is_set)
            await asyncio.sleep(0.2)
            gate.opened.set()
            assert await running.task is True
    rows = [await world.delivery(delivery_id) for delivery_id in ids]
    assert [row.status for row in rows] == ["succeeded"] * 3 + ["pending"] * 6
    assert [row.attempts_total for row in rows] == [1] * 3 + [0] * 6
    assert [row.fence for row in rows] == [1] * 3 + [2] * 3 + [0] * 3
    assert len(receiver.requests) == 3


async def test_stop_does_not_wait_for_a_long_sweep(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    """As after disabling an endpoint with a huge backlog: every round finds another full batch."""
    rounds = 0

    def always_more(worker: DeliveryWorker) -> None:
        async def endless_sweep() -> Swept:
            nonlocal rounds
            rounds += 1
            await asyncio.sleep(0.01)
            return Swept([], [uuid4()], more=True)

        worker._queue.sweep = endless_sweep  # type: ignore[method-assign]

    # A pause between rounds would be as long as the test.
    settings = worker_settings(own_database, world, 1, sweep_interval_seconds=60)
    async with running_worker(settings, prepare=always_more):
        await until(lambda: rounds > 5)
        started = time.perf_counter()
    assert time.perf_counter() - started < 1


async def test_worker_is_idle_without_work(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    """It polls with pauses, and stops at once although it is waiting."""
    calls = 0

    def count_claims(worker: DeliveryWorker) -> None:
        claim = worker._queue.claim

        async def counted(limit: int) -> object:
            nonlocal calls
            calls += 1
            return await claim(limit)

        worker._queue.claim = counted  # type: ignore[assignment,method-assign]

    settings = worker_settings(own_database, world, 1, poll_interval_seconds=0.2)
    async with running_worker(settings, prepare=count_claims):
        await asyncio.sleep(1)
        # Between 0.1 and 0.3 seconds apart.
        assert 3 <= calls <= 11
    slow = worker_settings(own_database, world, 1, poll_interval_seconds=60)
    started = time.perf_counter()
    async with running_worker(slow):
        await asyncio.sleep(0.3)
    assert time.perf_counter() - started < 2


# With a poll interval this long, a worker that sleeps instead of being woken fails the test.
LONG_POLL = 30


async def test_a_stored_result_wakes_the_claim_loop(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    """A fast endpoint is always at its limit, and gets its next deliveries without a pause."""
    async with running_receiver(answer(200)) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        ids = await world.deliveries(endpoint_id, 50)
        settings = worker_settings(
            own_database, world, receiver.port, poll_interval_seconds=LONG_POLL
        )
        assert settings.max_in_flight_per_endpoint == 5
        async with running_worker(settings):
            async with asyncio.timeout(10):
                for delivery_id in ids:
                    await until_status(world, delivery_id, "succeeded")


async def test_result_that_is_stored_while_claiming(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    """The claim looked too early to see the free place, so the worker must look again."""
    gate = Gate()

    def finish_during_the_second_claim(worker: DeliveryWorker) -> None:
        claim, calls = worker._queue.claim, 0

        async def slow_claim(limit: int) -> object:
            nonlocal calls
            claimed = await claim(limit)
            calls += 1
            if calls == 2:
                assert claimed is None
                gate.opened.set()
                await until(lambda: not worker._active)
            return claimed

        worker._queue.claim = slow_claim  # type: ignore[assignment,method-assign]

    async with running_receiver(gate.respond) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        ids = await world.deliveries(endpoint_id, 2)
        settings = worker_settings(
            own_database,
            world,
            receiver.port,
            poll_interval_seconds=LONG_POLL,
            max_in_flight_per_endpoint=1,
        )
        async with running_worker(settings, prepare=finish_during_the_second_claim):
            for delivery_id in ids:
                await until_status(world, delivery_id, "succeeded")


async def test_a_reclaimed_lease_wakes_the_claim_loop(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    async with running_receiver(answer(200)) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        _, waiting = await world.deliveries(endpoint_id, 2)
        assert await world.queue(lease_seconds=1).claim(1)  # by a worker that then crashes
        settings = worker_settings(
            own_database,
            world,
            receiver.port,
            poll_interval_seconds=LONG_POLL,
            max_in_flight_per_endpoint=1,
        )
        async with running_worker(settings):
            await until_status(world, waiting, "succeeded")


async def test_a_place_freed_by_another_worker_is_found_at_the_next_poll(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    async with running_receiver(answer(200)) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        _, waiting = await world.deliveries(endpoint_id, 2)
        other = world.queue()
        (held,) = await other.claim(1) or []
        settings = worker_settings(own_database, world, receiver.port, max_in_flight_per_endpoint=1)
        async with running_worker(settings):
            await asyncio.sleep(0.3)  # several polls
            assert (await world.delivery(waiting)).status == "pending"
            assert await other.record(held.claim, status_code=200, error_type=None, duration_ms=1)
            await until_status(world, waiting, "succeeded")


async def test_results_do_not_shorten_the_wait_after_an_error(
    world: QueueWorld, own_database: DatabaseSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Otherwise many results at once would hammer a database that is in trouble."""
    calls = 0

    def fail_after_the_first_claim(worker: DeliveryWorker) -> None:
        claim = worker._queue.claim

        async def claim_once(limit: int) -> object:
            nonlocal calls
            calls += 1
            if calls > 1:
                raise DatabaseUnavailableError("test")
            return await claim(limit)

        worker._queue.claim = claim_once  # type: ignore[assignment,method-assign]

    monkeypatch.setattr(Backoff, "next", lambda _: 30.0)
    gate = Gate()
    async with running_receiver(gate.respond) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        ids = await world.deliveries(endpoint_id, 5)
        settings = worker_settings(own_database, world, receiver.port)
        async with running_worker(settings, prepare=fail_after_the_first_claim):
            await until(lambda: calls == 2)
            gate.opened.set()
            for delivery_id in ids:
                await until_status(world, delivery_id, "succeeded")
            assert calls == 2
