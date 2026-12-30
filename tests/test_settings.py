import base64
import subprocess
import sys
from pathlib import Path

import pytest

from webhook_relay.settings import (
    ApiSettings,
    ConfigurationError,
    DatabaseSettings,
    load_settings,
)
from webhook_relay.url_policy import Receiver, UrlPolicy

GOOD_KEY = base64.b64encode(bytes(range(32))).decode()


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Hide the developer's .env file and settings."""
    monkeypatch.chdir(tmp_path)
    for name in ApiSettings.model_fields:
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
