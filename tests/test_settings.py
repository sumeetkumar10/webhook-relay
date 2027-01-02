import base64
import re
import subprocess
import sys
from pathlib import Path

import pytest

from webhook_relay.settings import (
    ApiSettings,
    ConfigurationError,
    DatabaseSettings,
    WorkerSettings,
    load_settings,
)
from webhook_relay.url_policy import Receiver, UrlPolicy

GOOD_KEY = base64.b64encode(bytes(range(32))).decode()


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Hide the developer's .env file and settings."""
    monkeypatch.chdir(tmp_path)
    for name in ApiSettings.model_fields | WorkerSettings.model_fields:
        monkeypatch.delenv(f"WEBHOOK_RELAY_{name.upper()}", raising=False)


def set_valid(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEBHOOK_RELAY_DATABASE_PASSWORD", "db-password")
    monkeypatch.setenv("WEBHOOK_RELAY_ENCRYPTION_KEY", GOOD_KEY)


def test_valid_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    set_valid(monkeypatch)
    settings = load_settings(ApiSettings)
    assert settings.encryption_key_bytes() == bytes(range(32))
    assert "db-password" not in repr(settings)
    assert GOOD_KEY not in repr(settings)


def test_endpoint_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    set_valid(monkeypatch)
    policy = load_settings(ApiSettings).url_policy()
    assert policy == UrlPolicy(frozenset({443}), frozenset())

    monkeypatch.setenv("WEBHOOK_RELAY_ALLOWED_ENDPOINT_PORTS", "443, 8443")
    monkeypatch.setenv("WEBHOOK_RELAY_RECEIVER_ALLOWLIST", "Receiver.test:8080,[::1]:9000")
    policy = load_settings(ApiSettings).url_policy()
    assert policy.allowed_ports == {443, 8443}
    assert policy.receiver_allowlist == {Receiver("receiver.test", 8080), Receiver("[::1]", 9000)}


def test_missing_settings_are_all_named() -> None:
    with pytest.raises(ConfigurationError) as caught:
        load_settings(ApiSettings)
    assert "WEBHOOK_RELAY_DATABASE_PASSWORD: Field required" in str(caught.value)
    assert "WEBHOOK_RELAY_ENCRYPTION_KEY: Field required" in str(caught.value)


def test_database_settings_do_not_need_the_encryption_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEBHOOK_RELAY_DATABASE_PASSWORD", "db-password")
    assert load_settings(DatabaseSettings).database_host == "localhost"


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("DATABASE_PASSWORD", ""),
        ("DATABASE_PORT", "not-a-port-5x"),
        ("DATABASE_PORT", "70000"),
        ("ALLOWED_ENDPOINT_PORTS", "443,https-port"),
        ("ALLOWED_ENDPOINT_PORTS", "443,65536"),
        ("RECEIVER_ALLOWLIST", "receiver-without-port"),
        ("RECEIVER_ALLOWLIST", "http://receiver.test:8080"),
        ("MAX_ACTIVE_ENDPOINTS", "0"),
        ("READINESS_TIMEOUT_SECONDS", "0"),
        ("DATABASE_TIMEOUT_SECONDS", "0"),
        ("ENCRYPTION_KEY", ""),
        ("ENCRYPTION_KEY", "not base64 at all!"),
        ("ENCRYPTION_KEY", base64.b64encode(b"k" * 31).decode()),
        ("ENCRYPTION_KEY", base64.b64encode(b"k" * 33).decode()),
        ("ENCRYPTION_KEY", bytes(range(32)).hex()),
        ("ENCRYPTION_KEY", GOOD_KEY.rstrip("=")),
        ("ENCRYPTION_KEY", base64.urlsafe_b64encode(b"\xff" * 32).decode()),
        ("ENCRYPTION_KEY", GOOD_KEY[:-1] + "é"),
    ],
)
def test_invalid_value_is_named_but_not_shown(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    set_valid(monkeypatch)
    monkeypatch.setenv(f"WEBHOOK_RELAY_{name}", value)
    with pytest.raises(ConfigurationError) as caught:
        load_settings(ApiSettings)
    message = str(caught.value)
    assert f"WEBHOOK_RELAY_{name}:" in message
    if len(value) > 5:
        assert value not in message
    # A traceback must not lead to the original error, which knows the value.
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None


def test_server_does_not_start_with_bad_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    set_valid(monkeypatch)
    monkeypatch.setenv("WEBHOOK_RELAY_ENCRYPTION_KEY", "very-secret-but-wrong")
    result = subprocess.run(
        [
            *(sys.executable, "-m", "uvicorn", "--factory", "--port", "0"),
            "webhook_relay.api.app:app_from_environment",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode != 0
    assert "WEBHOOK_RELAY_ENCRYPTION_KEY: Value error, must be standard base64" in result.stderr
    assert "Traceback" not in result.stderr
    assert "very-secret-but-wrong" not in result.stdout + result.stderr


def test_body_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    set_valid(monkeypatch)
    settings = load_settings(ApiSettings)
    assert (settings.max_payload_bytes, settings.body_timeout_seconds) == (262144, 10)
    for name, bad in (
        ("MAX_PAYLOAD_BYTES", "0"),
        ("MAX_PAYLOAD_BYTES", "1048577"),
        ("BODY_TIMEOUT_SECONDS", "0"),
        ("BODY_TIMEOUT_SECONDS", "61"),
        ("BODY_TIMEOUT_SECONDS", "nan"),
    ):
        with monkeypatch.context() as patch:
            patch.setenv(f"WEBHOOK_RELAY_{name}", bad)
            with pytest.raises(ConfigurationError, match=name):
                load_settings(ApiSettings)


def test_replay_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    set_valid(monkeypatch)
    settings = load_settings(ApiSettings)
    assert (settings.replay_batch_size, settings.replay_call_limit) == (500, 10_000)
    monkeypatch.setenv("WEBHOOK_RELAY_REPLAY_CALL_LIMIT", "500")
    load_settings(ApiSettings)
    monkeypatch.setenv("WEBHOOK_RELAY_REPLAY_CALL_LIMIT", "499")
    with pytest.raises(ConfigurationError, match="REPLAY_BATCH_SIZE must not be more"):
        load_settings(ApiSettings)


def test_worker_defaults_fit_together(monkeypatch: pytest.MonkeyPatch) -> None:
    set_valid(monkeypatch)
    settings = load_settings(WorkerSettings)
    assert (settings.request_timeout_seconds, settings.lease_seconds) == (15, 45)
    assert settings.shutdown_seconds() == 27 < settings.shutdown_grace_seconds


@pytest.mark.parametrize(
    ("changes", "named"),
    [
        # Exactly equal is not enough.
        ({"LEASE": "30"}, "LEASE_SECONDS must be longer"),
        ({"REQUEST_TIMEOUT": "30", "SHUTDOWN_GRACE": "60"}, "LEASE_SECONDS must be longer"),
        ({"DATABASE_TIMEOUT": "20", "SHUTDOWN_GRACE": "60"}, "LEASE_SECONDS must be longer"),
        ({"RESULT_TIMEOUT": "25", "SHUTDOWN_GRACE": "60"}, "LEASE_SECONDS must be longer"),
        ({"SHUTDOWN_GRACE": "27"}, "SHUTDOWN_GRACE_SECONDS must be longer"),
        ({"REQUEST_TIMEOUT": "18"}, "SHUTDOWN_GRACE_SECONDS must be longer"),
        ({"DATABASE_TIMEOUT": "18"}, "SHUTDOWN_GRACE_SECONDS must be longer"),
        ({"CONNECT_TIMEOUT": "16"}, "CONNECT_TIMEOUT_SECONDS must not be longer"),
    ],
)
def test_worker_times_must_fit_together(
    monkeypatch: pytest.MonkeyPatch, changes: dict[str, str], named: str
) -> None:
    set_valid(monkeypatch)
    for name, value in changes.items():
        monkeypatch.setenv(f"WEBHOOK_RELAY_{name}_SECONDS", value)
    with pytest.raises(ConfigurationError, match=named):
        load_settings(WorkerSettings)


def test_default_backoff_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """The longest backoff with full jitter is exactly the limit, which is allowed."""
    set_valid(monkeypatch)
    settings = load_settings(WorkerSettings)
    assert (settings.max_attempts, settings.backoff_base_seconds) == (10, 10)
    assert (settings.backoff_factor, settings.backoff_jitter) == (4, 0.2)
    assert (settings.backoff_max_seconds, settings.retry_after_limit_seconds) == (72_000, 86_400)


@pytest.mark.parametrize(
    ("changes", "named"),
    [
        ({"BACKOFF_BASE_SECONDS": "3", "BACKOFF_MAX_SECONDS": "2"}, "BACKOFF_BASE_SECONDS must"),
        ({"RETRY_AFTER_LIMIT_SECONDS": "86399"}, "RETRY_AFTER_LIMIT_SECONDS must"),
        ({"BACKOFF_JITTER": "0.21"}, "RETRY_AFTER_LIMIT_SECONDS must"),
        ({"BACKOFF_MAX_SECONDS": "72001"}, "RETRY_AFTER_LIMIT_SECONDS must"),
        ({"BACKOFF_FACTOR": "0.9"}, "BACKOFF_FACTOR"),
        ({"BACKOFF_FACTOR": "nan"}, "BACKOFF_FACTOR"),
        ({"BACKOFF_JITTER": "-0.1"}, "BACKOFF_JITTER"),
        ({"BACKOFF_BASE_SECONDS": "0"}, "BACKOFF_BASE_SECONDS"),
        ({"MAX_ATTEMPTS": "0"}, "MAX_ATTEMPTS"),
    ],
)
def test_backoff_must_fit_together(
    monkeypatch: pytest.MonkeyPatch, changes: dict[str, str], named: str
) -> None:
    set_valid(monkeypatch)
    for name, value in changes.items():
        monkeypatch.setenv(f"WEBHOOK_RELAY_{name}", value)
    with pytest.raises(ConfigurationError, match=named):
        load_settings(WorkerSettings)


def test_in_flight_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    set_valid(monkeypatch)
    settings = load_settings(WorkerSettings)
    assert settings.max_in_flight_per_endpoint == 5
    assert settings.max_in_flight_per_customer == 20
    assert not settings.one_customer_can_fill_it()

    # Equal limits are fine. A customer that can fill the worker is allowed, but worth a warning.
    monkeypatch.setenv("WEBHOOK_RELAY_MAX_IN_FLIGHT_PER_ENDPOINT", "20")
    for slots, fills in (("21", False), ("20", True), ("1", True)):
        monkeypatch.setenv("WEBHOOK_RELAY_SEND_SLOTS", slots)
        assert load_settings(WorkerSettings).one_customer_can_fill_it() is fills

    monkeypatch.setenv("WEBHOOK_RELAY_MAX_IN_FLIGHT_PER_ENDPOINT", "21")
    with pytest.raises(ConfigurationError, match="MAX_IN_FLIGHT_PER_ENDPOINT must not be more"):
        load_settings(WorkerSettings)
    for name in ("MAX_IN_FLIGHT_PER_ENDPOINT", "MAX_IN_FLIGHT_PER_CUSTOMER"):
        for bad in ("0", "-1", "1001", "1.5"):
            with monkeypatch.context() as patch:
                patch.setenv(f"WEBHOOK_RELAY_{name}", bad)
                with pytest.raises(ConfigurationError, match=f"{name}:"):
                    load_settings(WorkerSettings)


@pytest.mark.parametrize(
    ("longest", "jitter", "limit"), [("3", "0.1", "3.3"), ("7", "0.7", "11.9")]
)
def test_rounding_does_not_refuse_an_equal_limit(
    monkeypatch: pytest.MonkeyPatch, longest: str, jitter: str, limit: str
) -> None:
    set_valid(monkeypatch)
    monkeypatch.setenv("WEBHOOK_RELAY_BACKOFF_BASE_SECONDS", "1")
    monkeypatch.setenv("WEBHOOK_RELAY_BACKOFF_MAX_SECONDS", longest)
    monkeypatch.setenv("WEBHOOK_RELAY_BACKOFF_JITTER", jitter)
    monkeypatch.setenv("WEBHOOK_RELAY_RETRY_AFTER_LIMIT_SECONDS", limit)
    load_settings(WorkerSettings)


def test_bad_ca_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    set_valid(monkeypatch)
    empty = tmp_path / "empty.pem"
    empty.touch()
    for path in (tmp_path / "missing.pem", empty, tmp_path):
        monkeypatch.setenv("WEBHOOK_RELAY_RECEIVER_CA_FILE", str(path))
        with pytest.raises(ConfigurationError, match=r"RECEIVER_CA_FILE: .*PEM"):
            load_settings(WorkerSettings)


# Compose sets these on purpose. See test_metrics_listener.py.
METRICS = {"metrics_host", "metrics_port"}


def test_compose_passes_the_defaults_of_the_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    """compose.yaml repeats the defaults, so the two could drift apart."""
    compose = (Path(__file__).parent.parent / "compose.yaml").read_text()
    worker = compose[compose.index("\n  worker:\n") : compose.index("\n  # The rest starts only")]
    passed = dict(re.findall(r"(WEBHOOK_RELAY_\w+): \$\{\w+:-(.*)\}", worker))
    assert "stop_grace_period: ${WEBHOOK_RELAY_SHUTDOWN_GRACE_SECONDS:-30}s" in worker
    set_valid(monkeypatch)
    defaults = load_settings(WorkerSettings)
    for name, value in passed.items():
        monkeypatch.setenv(name, value)
    assert load_settings(WorkerSettings) == defaults
    named = {name.removeprefix("WEBHOOK_RELAY_").lower() for name in passed}
    expected = set(WorkerSettings.model_fields) - set(DatabaseSettings.model_fields)
    assert named == expected - {"encryption_key", "receiver_ca_file", *METRICS}


def test_compose_passes_the_defaults_of_the_api(monkeypatch: pytest.MonkeyPatch) -> None:
    compose = (Path(__file__).parent.parent / "compose.yaml").read_text()
    api = compose[compose.index("\n  api:\n") : compose.index("\n  worker:\n")]
    passed = dict(re.findall(r"(WEBHOOK_RELAY_\w+): \$\{\w+:-(.*)\}", api))
    set_valid(monkeypatch)
    defaults = load_settings(ApiSettings)
    for name, value in passed.items():
        monkeypatch.setenv(name, value)
    assert load_settings(ApiSettings) == defaults
    named = {name.removeprefix("WEBHOOK_RELAY_").lower() for name in passed}
    expected = set(ApiSettings.model_fields) - set(DatabaseSettings.model_fields)
    assert named == expected - {"encryption_key", *METRICS}


def test_short_retries_are_only_in_the_demo() -> None:
    root = Path(__file__).parent.parent
    assert "WEBHOOK_RELAY_BACKOFF_BASE_SECONDS: 1\n" in (root / "compose.demo.yaml").read_text()
    assert "WEBHOOK_RELAY_BACKOFF_BASE_SECONDS=10\n" in (root / ".env.example").read_text()
