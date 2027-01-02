"""Each test compares everything that was counted, so that an extra count fails as well."""

import asyncio
import re
from collections.abc import AsyncIterator

import pytest
from conftest import (
    PROJECT_ROOT,
    TestCustomer,
    api_settings,
    create_customer,
    register_endpoint,
    running_client,
    send_event,
)
from metrics_world import counts, samples
from postgres_faults import FreezableProxy
from prometheus_client import CollectorRegistry, generate_latest
from queue_world import ManualClock, QueueWorld, claim_one, queue_world
from receivers import LocalReceiver, Request, answer, running_receiver
from sqlalchemy import select, text, update
from worker_world import RunningWorker, running_worker, until, worker_settings

from webhook_relay import metrics as definitions
from webhook_relay.api.app import create_app
from webhook_relay.clients.webhook import WebhookClient
from webhook_relay.clock import SystemClock
from webhook_relay.metrics import ApiMetrics, WorkerMetrics
from webhook_relay.models import Customer, Delivery, Endpoint
from webhook_relay.services.delivery_worker import DeliveryWorker
from webhook_relay.settings import DatabaseSettings, WorkerSettings


@pytest.fixture
async def world(own_database: DatabaseSettings) -> AsyncIterator[QueueWorld]:
    async with queue_world(own_database, SystemClock()) as world:
        yield world


def url_of(receiver: LocalReceiver) -> str:
    return f"http://127.0.0.1:{receiver.port}/"


async def target(world: QueueWorld, receiver: LocalReceiver, count: int = 1) -> list[object]:
    endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
    return list(await world.deliveries(endpoint_id, count))


async def until_counted(running: RunningWorker, name: str, value: float = 1) -> None:
    """The metric comes right after the commit, so the row can change a moment earlier."""
    await until(lambda: samples(running.metrics.registry)[name] >= value)


# The API


async def test_new_and_repeated_events(own_database: DatabaseSettings) -> None:
    metrics = ApiMetrics()
    app = create_app(api_settings(own_database), metrics=metrics)
    async with running_client(app) as client, queue_world(own_database, SystemClock()) as world:
        customer = await create_customer(world.sessions)
        for _ in range(2):
            await register_endpoint(client, customer)
        for key in ("a", "b", "a"):
            assert (await send_event(client, customer, key)).status_code == 202
        assert counts(metrics.registry, "http_") == {
            "events_accepted_total{result=new}": 2,
            "events_accepted_total{result=repeated}": 1,
            "deliveries_created_total": 4,
        }


async def test_refused_events_count_only_as_requests(own_database: DatabaseSettings) -> None:
    metrics = ApiMetrics()
    app = create_app(api_settings(own_database), metrics=metrics)
    async with running_client(app) as client, queue_world(own_database, SystemClock()) as world:
        customer = await create_customer(world.sessions)
        assert (await send_event(client, customer, "a")).status_code == 202
        assert (await send_event(client, customer, "a", b"[1]")).status_code == 422
        assert (await send_event(client, customer, "b", b"nonsense")).status_code == 400
        stranger = TestCustomer(customer.id, customer.key_id, "whr_wrong")
        assert (await send_event(client, stranger, "c")).status_code == 401
    assert counts(metrics.registry) == {
        "events_accepted_total{result=new}": 1,
        "http_requests_total{method=POST,route=/v1/events,status=202}": 1,
        "http_requests_total{method=POST,route=/v1/events,status=400}": 1,
        "http_requests_total{method=POST,route=/v1/events,status=401}": 1,
        "http_requests_total{method=POST,route=/v1/events,status=422}": 1,
        "http_request_duration_seconds_count{route=/v1/events}": 4,
    }


async def test_an_event_without_an_answer_to_its_commit_counts_nothing(
    own_database: DatabaseSettings,
) -> None:
    """Whether it is stored is not known, and the client gets a 503."""
    metrics = ApiMetrics()
    async with (
        FreezableProxy(own_database).run() as proxy,
        queue_world(own_database, SystemClock()) as world,
    ):
        settings = api_settings(
            own_database,
            database_host="127.0.0.1",
            database_port=proxy.port,
            database_timeout_seconds=1,
            shutdown_timeout_seconds=1,
        )
        customer = await create_customer(world.sessions)
        async with running_client(create_app(settings, metrics=metrics)) as client:
            proxy.freeze_at_commit_after = b"INSERT INTO events"
            assert (await send_event(client, customer, "a")).status_code == 503
            proxy.thaw()
    assert counts(metrics.registry, "http_") == {}


async def test_paths_and_methods_of_strangers_are_not_labels(database: DatabaseSettings) -> None:
    metrics = ApiMetrics()
    async with running_client(create_app(api_settings(database), metrics=metrics)) as client:
        await client.get("/secret-path")
        await client.request("INVENTED", "/healthz")
        await client.get("/v1/events/evt_00000000000000000000000000")
    shown = generate_latest(metrics.registry).decode()
    assert 'method="GET",route="(no route)",status="404"' in shown
    assert 'method="other"' in shown
    assert 'route="/v1/events/{event_id}"' in shown
    for hidden in ("secret-path", "INVENTED", "evt_"):
        assert hidden not in shown


# Results


async def test_success(world: QueueWorld, own_database: DatabaseSettings) -> None:
    async with running_receiver(answer(204)) as receiver:
        await target(world, receiver, 3)
        async with running_worker(worker_settings(own_database, world, receiver.port)) as running:
            await until_counted(running, "attempts_total{result=succeeded}", 3)
    assert counts(running.metrics.registry) == {
        "attempts_total{result=succeeded}": 3,
        "delivery_outcomes_total{outcome=succeeded,reason=none}": 3,
        "due_to_claimed_seconds_count": 3,
        "claimed_to_recorded_seconds_count{outcome=succeeded}": 3,
        "accepted_to_succeeded_seconds_count": 3,
    }


async def test_retry_and_then_success(world: QueueWorld, own_database: DatabaseSettings) -> None:
    async def fail_once(request: Request, writer: asyncio.StreamWriter) -> None:
        await answer(500 if len(receiver.requests) == 1 else 204)(request, writer)

    async with running_receiver(fail_once) as receiver:
        await target(world, receiver)
        async with running_worker(worker_settings(own_database, world, receiver.port)) as running:
            await until_counted(running, "attempts_total{result=succeeded}")
    assert counts(running.metrics.registry) == {
        "attempts_total{result=http_status}": 1,
        "attempts_total{result=succeeded}": 1,
        "delivery_outcomes_total{outcome=retry,reason=none}": 1,
        "delivery_outcomes_total{outcome=succeeded,reason=none}": 1,
        "due_to_claimed_seconds_count": 2,
        "claimed_to_recorded_seconds_count{outcome=failed}": 1,
        "claimed_to_recorded_seconds_count{outcome=succeeded}": 1,
        "accepted_to_succeeded_seconds_count": 1,
    }


@pytest.mark.parametrize(
    ("status", "reason", "result"),
    [
        (500, "attempts_exhausted", "http_status"),
        (410, "gone", "http_status"),
        (None, "secret_error", "secret_error"),
    ],
)
async def test_final_failure(
    world: QueueWorld,
    own_database: DatabaseSettings,
    status: int | None,
    reason: str,
    result: str,
) -> None:
    async with running_receiver(answer(status or 200)) as receiver:
        await target(world, receiver)
        if status is None:
            async with world.sessions.begin() as session:
                await session.execute(update(Endpoint).values(secret_ciphertext=b"damaged"))
        settings = worker_settings(own_database, world, receiver.port, max_attempts=1)
        async with running_worker(settings) as running:
            await until_counted(
                running, f"delivery_outcomes_total{{outcome=failed,reason={reason}}}"
            )
    assert counts(running.metrics.registry) == {
        f"attempts_total{{result={result}}}": 1,
        f"delivery_outcomes_total{{outcome=failed,reason={reason}}}": 1,
        "due_to_claimed_seconds_count": 1,
        "claimed_to_recorded_seconds_count{outcome=failed}": 1,
    }


@pytest.mark.parametrize(("max_attempts", "outcome"), [(2, "retry"), (1, "failed")])
async def test_reclaimed_lease(
    own_database: DatabaseSettings, max_attempts: int, outcome: str
) -> None:
    clock = ManualClock()
    async with queue_world(own_database, clock) as world:
        _, _, (delivery_id,) = await world.new_target()
        await claim_one(world.queue())
        clock.advance(3600)
        settings = worker_settings(
            own_database, world, max_attempts=max_attempts, backoff_base_seconds=60
        )
        async with running_worker(settings, clock) as running:
            await until_counted(running, f"leases_reclaimed_total{{outcome={outcome}}}")
        row = await world.delivery(delivery_id)
    reason = "none" if outcome == "retry" else "attempts_exhausted"
    assert row.status == ("pending" if outcome == "retry" else "failed")
    assert counts(running.metrics.registry) == {
        "attempts_total{result=worker_crash}": 1,
        f"delivery_outcomes_total{{outcome={outcome},reason={reason}}}": 1,
        f"leases_reclaimed_total{{outcome={outcome}}}": 1,
    }


async def test_late_result_is_dropped_and_is_no_outcome(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    """Another worker takes the delivery over while this one waits for the answer."""
    opened = asyncio.Event()

    async def wait(request: Request, writer: asyncio.StreamWriter) -> None:
        await opened.wait()
        await answer(200)(request, writer)

    async with running_receiver(wait) as receiver:
        await target(world, receiver)
        settings = worker_settings(own_database, world, receiver.port, sweep_interval_seconds=60)
        async with running_worker(settings) as running:
            await until(lambda: len(receiver.requests) == 1)
            async with world.sessions.begin() as session:
                await session.execute(
                    text("UPDATE deliveries SET fence = fence + 1, next_attempt_at = now()")
                )
            opened.set()
            await until_counted(running, "results_dropped_total{kind=result}")
    assert counts(running.metrics.registry) == {
        "due_to_claimed_seconds_count": 1,
        "results_dropped_total{kind=result}": 1,
    }


async def test_result_whose_commit_fails_is_not_counted(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    """The transaction itself works until its last moment, when a trigger refuses the commit."""
    async with world.sessions.begin() as session:
        for statement in (
            "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql"
            " AS 'BEGIN RAISE EXCEPTION ''refused''; END'",
            "CREATE CONSTRAINT TRIGGER refuse AFTER UPDATE ON deliveries"
            " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW"
            " WHEN (NEW.status = 'succeeded') EXECUTE FUNCTION refuse()",
        ):
            await session.execute(text(statement))
    async with running_receiver(answer(200)) as receiver:
        await target(world, receiver)
        settings = worker_settings(own_database, world, receiver.port, sweep_interval_seconds=60)
        async with running_worker(settings) as running:
            await until(lambda: len(receiver.requests) == 1)
            await until(lambda: samples(running.metrics.registry)["send_slots_busy"] == 0)
    assert counts(running.metrics.registry) == {"due_to_claimed_seconds_count": 1}


async def test_stopped_deliveries(world: QueueWorld, own_database: DatabaseSettings) -> None:
    _, endpoint_id, _ = await world.new_target(3)
    async with world.sessions.begin() as session:
        await session.execute(
            update(Endpoint).where(Endpoint.id == endpoint_id).values(generation=1)
        )
    name = "delivery_outcomes_total{outcome=failed,reason=endpoint_disabled}"
    async with running_worker(worker_settings(own_database, world)) as running:
        await until_counted(running, name)
    assert counts(running.metrics.registry) == {name: 3}


async def test_released_at_shutdown(world: QueueWorld, own_database: DatabaseSettings) -> None:
    def stop_while_claiming(worker: DeliveryWorker) -> None:
        claim = worker._queue.claim

        async def claim_and_stop(limit: int) -> object:
            claimed = await claim(limit)
            worker.stop()
            return claimed

        worker._queue.claim = claim_and_stop  # type: ignore[assignment,method-assign]

    await world.new_target(2)
    settings = worker_settings(own_database, world)
    async with running_worker(settings, prepare=stop_while_claiming) as running:
        await running.task
    assert counts(running.metrics.registry) == {
        "due_to_claimed_seconds_count": 2,
        "deliveries_released_total": 2,
    }


# Claims


async def test_claim_results(world: QueueWorld, own_database: DatabaseSettings) -> None:
    def name(result: str) -> str:
        return f"claim_duration_seconds_count{{result={result}}}"

    async with running_receiver(answer(200)) as receiver:
        settings = worker_settings(own_database, world, receiver.port)
        async with running_worker(settings) as running:
            await until_counted(running, name("nothing"), 3)
            seen = samples(running.metrics.registry)
            assert (seen[name("raced")], seen[name("claimed")], seen[name("error")]) == (0, 0, 0)

            endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
            await world.deliveries(endpoint_id)
            await until_counted(running, name("claimed"))
            # Another worker holds the endpoint, but not the customer.
            async with world.sessions.begin() as session:
                await session.execute(
                    select(Endpoint)
                    .where(Endpoint.id == endpoint_id)
                    .with_for_update(key_share=True)
                )
                await world.deliveries(endpoint_id)
                await until_counted(running, name("raced"), 3)
            await until_counted(running, name("claimed"), 2)
            assert samples(running.metrics.registry)[name("error")] == 0


async def test_failed_claim(world: QueueWorld, own_database: DatabaseSettings) -> None:
    def break_it(worker: DeliveryWorker) -> None:
        async def fail(_: int) -> None:
            raise RuntimeError("broken")

        worker._queue.claim = fail  # type: ignore[assignment,method-assign]

    async with running_worker(worker_settings(own_database, world), prepare=break_it) as running:
        await until_counted(running, "claim_duration_seconds_count{result=error}")
    found = counts(running.metrics.registry, "nothing is ignored")
    assert set(found) == {"claim_duration_seconds_count{result=error}"}


async def test_busy_slots_come_back(
    world: QueueWorld, own_database: DatabaseSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After success, failure and an unexpected error."""
    opened = asyncio.Event()

    async def wait(request: Request, writer: asyncio.StreamWriter) -> None:
        await opened.wait()
        await answer(200 if len(receiver.requests) % 2 else 410)(request, writer)

    post = WebhookClient.post

    async def sometimes_break(self: WebhookClient, url: str, *rest: object) -> object:
        result = await post(self, url, *rest)  # type: ignore[arg-type]
        if result.status_code == 410:
            raise RuntimeError("unexpected")
        return result

    monkeypatch.setattr(WebhookClient, "post", sometimes_break)
    async with running_receiver(wait) as receiver:
        await target(world, receiver, 4)
        settings = worker_settings(own_database, world, receiver.port, send_slots=7)
        async with running_worker(settings) as running:
            await until(lambda: samples(running.metrics.registry)["send_slots_busy"] == 4)
            assert samples(running.metrics.registry)["send_slots"] == 7
            opened.set()
            await until(lambda: samples(running.metrics.registry)["send_slots_busy"] == 0)


# Waiting times


async def test_exact_waiting_times(own_database: DatabaseSettings) -> None:
    """A first attempt that waits 3 seconds and takes 2, then a retry that waits 5 and takes 2."""
    clock = ManualClock()

    async def respond(request: Request, writer: asyncio.StreamWriter) -> None:
        clock.advance(2)
        await answer(500 if len(receiver.requests) == 1 else 200)(request, writer)

    async with queue_world(own_database, clock) as world, running_receiver(respond) as receiver:
        endpoint_id = await world.endpoint(await world.customer(), url_of(receiver))
        (delivery_id,) = await world.deliveries(endpoint_id)
        clock.advance(3)
        settings = worker_settings(
            own_database,
            world,
            receiver.port,
            lease_seconds=3600,
            backoff_base_seconds=10,
            backoff_jitter=0,
        )
        async with running_worker(settings, clock) as running:
            await until_counted(running, "attempts_total{result=http_status}")
            row = await world.delivery(delivery_id)
            assert row.status == "pending"
            clock.advance(10 + 5)
            await until_counted(running, "attempts_total{result=succeeded}")
    found = samples(running.metrics.registry)
    # The helper makes deliveries due one microsecond before they are created.
    assert found["due_to_claimed_seconds_sum"] == pytest.approx(3 + 5, abs=1e-5)
    assert found["claimed_to_recorded_seconds_sum{outcome=failed}"] == 2
    assert found["claimed_to_recorded_seconds_sum{outcome=succeeded}"] == 2
    assert found["accepted_to_succeeded_seconds_sum"] == 3 + 2 + 10 + 5 + 2


async def test_replayed_delivery_has_no_arrival_time(
    world: QueueWorld, own_database: DatabaseSettings
) -> None:
    async with running_receiver(answer(200)) as receiver:
        await target(world, receiver)
        async with world.sessions.begin() as session:
            # As after one failed attempt and a replay.
            await session.execute(update(Delivery).values(attempts_total=1))
            await session.execute(
                text(
                    "INSERT INTO attempts (id, delivery_id, attempt_number, outcome, error_type,"
                    " started_at, finished_at, duration_ms) SELECT gen_random_uuid(), id, 1,"
                    " 'failed', 'timeout', now(), now(), 1 FROM deliveries"
                )
            )
        async with running_worker(worker_settings(own_database, world, receiver.port)) as running:
            await until_counted(running, "attempts_total{result=succeeded}")
    found = samples(running.metrics.registry)
    assert found["accepted_to_succeeded_seconds_count"] == 0
    assert found["due_to_claimed_seconds_count"] == 1


# Labels and buckets

LABELS = {
    "method": {*definitions.METHODS, "other"},
    "status": {"200", "202", "401", "404"},
    "result": {
        *(*definitions.ATTEMPT_RESULTS, "new", "repeated"),
        *("claimed", "raced", "nothing", "error"),
    },
    "outcome": {"succeeded", "retry", "failed"},
    "reason": {"none", *definitions.FAILURE_REASONS},
    "kind": {"result", "release"},
}


async def test_labels_hold_no_ids_and_no_urls(own_database: DatabaseSettings) -> None:
    """One event with a success, and one with a failure, a retry and a final failure."""
    api = ApiMetrics()
    async with (
        queue_world(own_database, SystemClock()) as world,
        running_receiver(answer(200)) as good,
        running_receiver(answer(500)) as bad,
    ):
        customer = await create_customer(world.sessions)
        settings = api_settings(own_database)
        app = create_app(settings, metrics=api)
        endpoints = [await world.endpoint(customer.id, url_of(item)) for item in (good, bad)]
        async with running_client(app) as client:
            for path in (f"/v1/endpoints/{endpoints[0]}", "/v1/endpoints", f"/{customer.id}"):
                await client.get(path, headers=customer.auth)
            event = (await send_event(client, customer, "my-idempotency-key")).json()["id"]
            await client.get(f"/v1/events/{event}", headers=customer.auth)
        both = worker_settings(own_database, world, good.port, bad.port, max_attempts=2)
        async with running_worker(both) as running:
            await until_counted(
                running, "delivery_outcomes_total{outcome=failed,reason=attempts_exhausted}"
            )
            await until_counted(running, "attempts_total{result=succeeded}")
        async with world.sessions() as session:
            names = list(await session.scalars(select(Customer.name)))
            ids = [str(item) for item in await session.scalars(select(Delivery.id))]
    routes = {"(no route)", "/v1/endpoints", "/v1/events"}
    for registry in (api.registry, running.metrics.registry):
        check_labels(registry, routes)
        shown = generate_latest(registry).decode()
        hidden = [str(customer.id), *map(str, endpoints), *ids, *names, event, "my-idempotency"]
        for value in (*hidden, str(good.port), "http:", "127.0.0.1"):
            assert value not in shown
        assert not re.search(r"[0-9a-f]{8}-[0-9a-f]{4}", shown)


def check_labels(registry: CollectorRegistry, routes: set[str]) -> None:
    for metric in registry.collect():
        for sample in metric.samples:
            for name, value in sample.labels.items():
                if name == "route":
                    assert value in routes or re.fullmatch(r"/v1/\w+/\{\w+\}", value), value
                elif name != "le":
                    assert value in LABELS[name], (sample.name, name, value)


def test_every_result_starts_at_zero() -> None:
    found = samples(WorkerMetrics().registry)
    for reason in definitions.FAILURE_REASONS:
        assert found[f"delivery_outcomes_total{{outcome=failed,reason={reason}}}"] == 0
    for result in definitions.ATTEMPT_RESULTS:
        assert found[f"attempts_total{{result={result}}}"] == 0


def test_longest_expected_waits_fit_the_buckets() -> None:
    """With the defaults, nothing that we expect can land only in the last, endless bucket."""
    fields = WorkerSettings.model_fields
    value = {name: field.default for name, field in fields.items()}
    waits = [
        min(
            value["backoff_max_seconds"],
            value["backoff_base_seconds"] * value["backoff_factor"] ** number,
        )
        * (1 + value["backoff_jitter"])
        for number in range(value["max_attempts"] - 1)
    ]
    # Each attempt can also crash, and then takes as long as its lease and one sweep.
    each = value["lease_seconds"] + value["sweep_interval_seconds"]
    longest = sum(waits) + value["max_attempts"] * each
    assert 2 * 86_400 < longest < 3 * 86_400
    assert any(longest <= limit for limit in definitions.ARRIVAL_BUCKETS)
    # Receivers can ask for a longer wait after every attempt.
    asked = (value["max_attempts"] - 1) * value["retry_after_limit_seconds"]
    assert asked + value["max_attempts"] * each <= definitions.ARRIVAL_BUCKETS[-1]
    # A backlog of some minutes, and a service that was down for a night.
    assert sum(60 <= limit <= 900 for limit in definitions.WAIT_BUCKETS) >= 3
    assert definitions.WAIT_BUCKETS[-1] >= 12 * 3600
    # A result is stored before its lease ends. A claim ends at the database timeout.
    assert definitions.DELIVER_BUCKETS[-1] >= value["lease_seconds"]
    assert definitions.CLAIM_BUCKETS[-1] > value["database_timeout_seconds"]


def test_long_waits_are_seen_in_a_real_bucket() -> None:
    metrics = WorkerMetrics()
    start = ManualClock().now()
    clock = ManualClock()
    clock.advance(66 * 3600)
    metrics.arrived(start, clock.now())
    clock = ManualClock()
    clock.advance(20 * 60)
    metrics.waited(start, clock.now())
    found = samples(metrics.registry)
    assert found["accepted_to_succeeded_seconds_bucket{le=86400.0}"] == 0
    assert found["accepted_to_succeeded_seconds_bucket{le=259200.0}"] == 1
    assert found["due_to_claimed_seconds_bucket{le=900.0}"] == 0
    assert found["due_to_claimed_seconds_bucket{le=3600.0}"] == 1


def test_plan_lists_the_buckets() -> None:
    """PLAN.md section 7.12 shows them with their reasons."""
    plan = (PROJECT_ROOT / "docs" / "PLAN.md").read_text()
    for name, buckets in definitions.all_buckets().items():
        values = ", ".join(f"{value:,}" for value in buckets)
        assert f"| `{name}` | {values} |" in plan, name
