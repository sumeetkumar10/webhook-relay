"""Secrets must not reach the logs, error responses or the database."""

import base64
import io
import logging
from collections.abc import Iterator

import pytest
from conftest import TestCustomer, api_settings, running_client, send_event
from queue_world import queue_world
from receivers import answer, running_receiver
from sqlalchemy import text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from worker_world import running_worker, until_status, worker_settings

from webhook_relay.api.app import create_app
from webhook_relay.clock import SystemClock
from webhook_relay.logging import SafeFormatter, configure_logging
from webhook_relay.models import Base, Endpoint
from webhook_relay.settings import DatabaseSettings
from webhook_relay.url_policy import UrlPolicy


@pytest.fixture
def logs() -> Iterator[io.StringIO]:
    """Everything that any library logs, at the most detailed level, in our format."""
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(SafeFormatter("%(name)s %(message)s"))
    loggers = [logging.getLogger(name) for name in ("", "sqlalchemy", "asyncio")]
    levels = [logger.level for logger in loggers]
    for logger in loggers:
        logger.setLevel(logging.DEBUG)
    loggers[0].addHandler(handler)
    # The test client logs the URLs that it requests. It is not part of the service.
    logging.getLogger("httpx").disabled = True
    yield stream
    logging.getLogger("httpx").disabled = False
    loggers[0].removeHandler(handler)
    for logger, level in zip(loggers, levels, strict=True):
        logger.setLevel(level)


async def dump_database(sessions: async_sessionmaker[AsyncSession]) -> str:
    async with sessions() as session:
        rows = [
            row
            for table in Base.metadata.tables
            for row in await session.scalars(text(f"SELECT t::text FROM {table} t"))
        ]
    return "\n".join(rows)


async def test_full_flow_leaves_no_secret_behind(
    database: DatabaseSettings,
    customer: TestCustomer,
    sessions: async_sessionmaker[AsyncSession],
    logs: io.StringIO,
) -> None:
    settings = api_settings(database)
    async with running_client(create_app(settings)) as client:
        created = await client.post(
            "/v1/endpoints", json={"url": "https://example.com/url-marker"}, headers=customer.auth
        )
        secret = created.json()["signing_secret"]
        await client.get("/v1/endpoints", headers=customer.auth)
        # Mistakes that put secrets where they do not belong.
        await client.get(f"/v1/endpoints/{secret}?key={customer.api_key}", headers=customer.auth)
        await client.get(f"/nowhere/{secret}", headers={"Authorization": f"Basic {secret}"})
        for body in ({"url": f"https://u:{secret}@example.com/"}, {secret: 1}, {"url": [secret]}):
            refused = await client.post("/v1/endpoints", json=body, headers=customer.auth)
            assert refused.status_code in {400, 422}
            assert secret not in refused.text

    raw = base64.b64decode(secret.removeprefix("whsec_"))
    secrets_in_any_form = [
        customer.api_key,
        customer.api_key.removeprefix("whr_"),
        customer.api_key.encode().hex(),
        secret,
        secret.removeprefix("whsec_"),
        raw.hex(),
        secret.encode().hex(),
        settings.encryption_key.get_secret_value(),
        settings.encryption_key_bytes().hex(),
        settings.database_password.get_secret_value(),
    ]
    logged, stored = logs.getvalue(), await dump_database(sessions)
    assert "POST /v1/endpoints 201" in logged
    assert "INSERT INTO endpoints" in logged
    assert customer.id.hex in stored.replace("-", "")
    for value in secrets_in_any_form:
        assert value not in logged
        assert value not in stored
    assert "url-marker" not in "\n".join(
        line for line in logged.splitlines() if not line.startswith("sqlalchemy")
    )


async def test_database_error_does_not_repeat_the_row(
    database: DatabaseSettings,
    customer: TestCustomer,
    logs: io.StringIO,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Skip our own length check, so that Postgres refuses the row and describes it.
    monkeypatch.setattr(UrlPolicy, "normalise", lambda _, url: url)
    url = "https://row-marker.example/" + "p" * 2048
    app = create_app(api_settings(database))
    async with running_client(app) as client:
        response = await client.post("/v1/endpoints", json={"url": url}, headers=customer.auth)
        assert response.status_code == 500
        assert response.json() == {
            "error": {"code": "internal_error", "message": "Internal server error"}
        }

        with pytest.raises(IntegrityError) as caught:
            await app.state.services.endpoints.register(customer.id, url)
    # This is the danger: the message itself does repeat the row.
    assert "row-marker" in str(caught.value)
    logging.getLogger("uvicorn.error").error("Exception in ASGI application", exc_info=caught.value)
    logged = logs.getvalue()
    assert "sqlalchemy.exc.IntegrityError" in logged
    assert "Traceback:" in logged
    assert "CheckViolationError (sqlstate 23514, constraint ck_endpoints_url_length)" in logged
    # Neither the message, the detail nor the parameters.
    for leaked in ("row-marker", "violates check", "Failing row"):
        assert leaked not in logged
    # SQLAlchemy's debug log, which only this test turns on, does show ids. The exception must not.
    _, _, logged_exception = logged.partition("Exception in ASGI application")
    assert "CheckViolationError" in logged_exception
    assert str(customer.id) in str(caught.value)
    assert str(customer.id) not in logged_exception


async def test_event_payload_and_key_do_not_leak(
    database: DatabaseSettings, customer: TestCustomer, logs: io.StringIO
) -> None:
    payload, key = b'{"card": "payload-marker"}', "key-marker"
    app = create_app(api_settings(database))
    async with running_client(app) as client:
        responses = [
            await send_event(client, customer, *request)
            for request in (
                (key, payload),
                (key, payload),
                (key, payload + b" "),
                (key, payload + b"}"),
                (f"{key} {key}", payload),
            )
        ]
        # Skip our own check of the length, so that Postgres refuses the row and describes it.
        with pytest.raises(IntegrityError) as caught:
            await app.state.services.events.accept(customer.id, key * 30, payload)
    assert [response.status_code for response in responses] == [202, 202, 422, 400, 400]
    assert key in str(caught.value)
    logging.getLogger("uvicorn.error").error("Exception in ASGI application", exc_info=caught.value)
    logged = logs.getvalue()
    assert "INSERT INTO events" in logged
    assert "constraint ck_events_idempotency_key_length" in logged
    for text_seen in (logged, *(response.text for response in responses)):
        for marker in ("payload-marker", b"payload-marker".hex(), key):
            assert marker not in text_seen


async def test_query_parameters_and_reasons_do_not_leak(
    database: DatabaseSettings, customer: TestCustomer, logs: io.StringIO
) -> None:
    """What a client puts into the new routes is neither logged nor repeated."""
    endpoint = f"ep_{'0' * 32}"
    async with running_client(create_app(api_settings(database))) as client:
        responses = [
            await client.get(f"/v1/endpoints?cursor={'marker' * 4}", headers=customer.auth),
            await client.get("/v1/deliveries?status=marker", headers=customer.auth),
            await client.get("/v1/deliveries?status=failed&marker=1", headers=customer.auth),
            await client.post("/v1/deliveries/dlv_marker/replay", headers=customer.auth),
            await client.patch(
                f"/v1/endpoints/{endpoint}", json={"status": "marker"}, headers=customer.auth
            ),
            await client.post(
                f"/v1/endpoints/{endpoint}/replay-failed",
                json={"failure_reason": "marker"},
                headers=customer.auth,
            ),
        ]
    assert [response.status_code for response in responses] == [400, 400, 400, 404, 422, 400]
    logged = logs.getvalue()
    assert "POST /v1/endpoints/{endpoint_id}/replay-failed 400" in logged
    for text_seen in (logged, *(response.text for response in responses)):
        assert "marker" not in text_seen


def format_error(error: Exception) -> str:
    return SafeFormatter().formatException((type(error), error, None))


def test_postgres_error_without_a_constraint_logs_only_its_code() -> None:
    class PostgresLikeError(Exception):
        sqlstate = "42703"
        constraint_name = None

    assert format_error(PostgresLikeError("hidden")).endswith("PostgresLikeError (sqlstate 42703)")


def test_unexpected_text_in_the_error_fields_is_not_logged() -> None:
    class PostgresLikeError(Exception):
        sqlstate = "hidden"
        constraint_name = "hidden\nsecond line"

    assert "hidden" not in format_error(PostgresLikeError("hidden"))


async def test_worker_leaks_nothing(own_database: DatabaseSettings, logs: io.StringIO) -> None:
    """A success, a failure, a damaged secret and an unexpected error, at our real log levels."""
    configured = [logging.getLogger(name) for name in ("httpx", "httpcore")]
    for logger in configured:
        logger.disabled = False
        # Everything below WARNING would show URLs and headers. configure_logging turns it off.
        logger.setLevel(logging.WARNING)
    payload = b'{"card": "payload-marker"}'
    async with (
        queue_world(own_database, SystemClock()) as world,
        running_receiver(answer(200)) as receiver,
        running_receiver(answer(503, ["Retry-After: header-marker"])) as broken,
    ):
        customer_id = await world.customer()
        ids = []
        for port in (receiver.port, broken.port, receiver.port):
            endpoint_id = await world.endpoint(
                customer_id, f"http://127.0.0.1:{port}/url-marker?token=url-marker"
            )
            ids += await world.deliveries(endpoint_id, payload=payload)
        async with world.sessions.begin() as session:
            await session.execute(
                update(Endpoint).where(Endpoint.id == endpoint_id).values(secret_ciphertext=b"bad")
            )
        settings = worker_settings(own_database, world, receiver.port, broken.port, max_attempts=1)
        async with running_worker(settings):
            await until_status(world, ids[0], "succeeded")
            await until_status(world, ids[1], "failed")
            await until_status(world, ids[2], "failed")
    logged = "\n".join(
        line for line in logs.getvalue().splitlines() if not line.startswith("sqlalchemy")
    )
    assert "attempt 1: succeeded, status 200" in logged
    assert "attempt 1: http_status, status 503" in logged
    assert "the signing secret cannot be decrypted" in logged
    signature = receiver.requests[0].headers["webhook-signature"]
    secret_values = [signature.removeprefix("v1,"), settings.encryption_key.get_secret_value()]
    for secret in world.secrets.values():
        secret_values += [secret.hex(), base64.b64encode(secret).decode()]
    for value in (
        "payload-marker",
        b"payload-marker".hex(),
        "url-marker",
        "header-marker",
        *secret_values,
    ):
        assert value not in logged
        assert value not in repr(settings)


def test_http_libraries_do_not_log_urls(monkeypatch: pytest.MonkeyPatch) -> None:
    root = logging.getLogger()
    # Put everything back that configure_logging changes.
    monkeypatch.setattr(root, "handlers", root.handlers)
    monkeypatch.setattr(root, "level", root.level)
    for name in ("httpx", "httpcore", "uvicorn", "uvicorn.error", "uvicorn.access"):
        logger = logging.getLogger(name)
        for attribute in ("level", "handlers", "propagate", "disabled"):
            monkeypatch.setattr(logger, attribute, getattr(logger, attribute))
    configure_logging()
    for name in ("httpx", "httpcore.connection", "httpcore.http11"):
        assert not logging.getLogger(name).isEnabledFor(logging.INFO)
