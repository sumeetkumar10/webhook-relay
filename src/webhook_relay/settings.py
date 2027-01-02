"""All configuration. No other module reads the environment."""

import base64
import binascii
import ssl
from pathlib import Path
from typing import Annotated, Self

from pydantic import Field, SecretStr, ValidationError, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from webhook_relay.url_policy import Receiver, UrlPolicy, parse_receiver

ENV_PREFIX = "WEBHOOK_RELAY_"
ENCRYPTION_KEY_BYTES = 32

# For closing the database connections of a worker.
CLOSE_SECONDS = 2.0

DAY_SECONDS = 86_400

type Seconds = Annotated[float, Field(gt=0, le=60)]
type Port = Annotated[int, Field(ge=1, le=65535)]


class ConfigurationError(Exception):
    """Settings are missing or invalid. The message names settings, never their values."""


class DatabaseSettings(BaseSettings):
    """What the CLI and the migrations need."""

    model_config = SettingsConfigDict(
        env_prefix=ENV_PREFIX,
        env_file=".env",
        extra="ignore",
        frozen=True,
        hide_input_in_errors=True,
    )

    database_host: Annotated[str, Field(min_length=1)] = "localhost"
    database_port: Annotated[int, Field(ge=1, le=65535)] = 5432
    database_name: Annotated[str, Field(min_length=1)] = "webhook_relay"
    database_user: Annotated[str, Field(min_length=1)] = "webhook_relay"
    database_password: Annotated[SecretStr, Field(min_length=1)]


class ListenerSettings(DatabaseSettings):
    """What every process with metrics needs."""

    # For one transaction. An API request has at most two: the API key check, then its own work.
    database_timeout_seconds: Seconds = 5.0
    # No port means no listener. Never the port of the public API. See PLAN.md section 7.12.
    metrics_host: Annotated[str, Field(min_length=1)] = "127.0.0.1"
    metrics_port: Port | None = None

    @field_validator("metrics_port", mode="before")
    @classmethod
    def _empty_means_none(cls, value: object) -> object:
        return None if value == "" else value


class ExporterSettings(ListenerSettings):
    """The queue exporter needs no encryption key, so it does not get one."""

    metrics_port: Port = 9100
    metrics_refresh_seconds: Seconds = 5.0


class ServiceSettings(ListenerSettings):
    """What the API and the worker both need. They must agree on these."""

    encryption_key: SecretStr
    # Both lists are comma-separated in the environment.
    allowed_endpoint_ports: Annotated[frozenset[Port], NoDecode] = frozenset({443})
    receiver_allowlist: Annotated[frozenset[Receiver], NoDecode] = frozenset()

    @field_validator("encryption_key")
    @classmethod
    def _check_encryption_key(cls, value: SecretStr) -> SecretStr:
        decode_encryption_key(value)
        return value

    @field_validator("allowed_endpoint_ports", mode="before")
    @classmethod
    def _split_ports(cls, value: object) -> object:
        return _split(value) if isinstance(value, str) else value

    @field_validator("receiver_allowlist", mode="before")
    @classmethod
    def _parse_receivers(cls, value: object) -> object:
        if isinstance(value, str):
            return frozenset(parse_receiver(item) for item in _split(value))
        return value

    def url_policy(self) -> UrlPolicy:
        return UrlPolicy(self.allowed_endpoint_ports, self.receiver_allowlist)

    def encryption_key_bytes(self) -> bytes:
        return decode_encryption_key(self.encryption_key)


class ApiSettings(ServiceSettings):
    max_active_endpoints: Annotated[int, Field(ge=1, le=1000)] = 20
    # Both apply to every request body, not only to events.
    max_payload_bytes: Annotated[int, Field(ge=1, le=1024 * 1024)] = 256 * 1024
    body_timeout_seconds: Seconds = 10.0
    readiness_timeout_seconds: Seconds = 2.0
    shutdown_timeout_seconds: Seconds = 5.0
    # Deliveries in one transaction, and in one call, of a bulk replay.
    replay_batch_size: Annotated[int, Field(ge=1, le=1000)] = 500
    replay_call_limit: Annotated[int, Field(ge=1, le=100_000)] = 10_000

    @model_validator(mode="after")
    def _check_replay(self) -> Self:
        if self.replay_batch_size > self.replay_call_limit:
            raise ValueError("REPLAY_BATCH_SIZE must not be more than REPLAY_CALL_LIMIT")
        return self


class WorkerSettings(ServiceSettings):
    """See PLAN.md section 7.6 for how the time limits fit together."""

    # An extra authority for receivers on the allowlist only. For tests.
    receiver_ca_file: Path | None = None
    # From the DNS lookup to the end of the response.
    request_timeout_seconds: Seconds = 15.0
    # For each address of a receiver.
    connect_timeout_seconds: Seconds = 5.0
    max_response_bytes: Annotated[int, Field(ge=1, le=1024 * 1024)] = 64 * 1024
    # For storing a result or giving back a delivery, all tries together.
    result_timeout_seconds: Seconds = 10.0
    lease_seconds: Annotated[float, Field(gt=0, le=3600)] = 45.0
    # How long Docker waits after SIGTERM. compose.yaml uses the same variable.
    shutdown_grace_seconds: Annotated[float, Field(gt=0, le=600)] = 30.0
    send_slots: Annotated[int, Field(ge=1, le=1000)] = 50
    claim_batch_size: Annotated[int, Field(ge=1, le=100)] = 10
    # Across all workers, so they must all have the same values. See PLAN.md section 7.10.
    max_in_flight_per_endpoint: Annotated[int, Field(ge=1, le=1000)] = 5
    max_in_flight_per_customer: Annotated[int, Field(ge=1, le=1000)] = 20
    poll_interval_seconds: Seconds = 0.5
    sweep_interval_seconds: Seconds = 5.0
    # For failed and for crashed attempts. See PLAN.md section 7.9.
    max_attempts: Annotated[int, Field(ge=1, le=100)] = 10
    backoff_base_seconds: Annotated[float, Field(gt=0, le=3600)] = 10.0
    backoff_factor: Annotated[float, Field(ge=1, le=10)] = 4.0
    backoff_max_seconds: Annotated[float, Field(gt=0, le=7 * DAY_SECONDS)] = 72_000.0
    # The largest random part that is added, as a share of the backoff.
    backoff_jitter: Annotated[float, Field(ge=0, le=1)] = 0.2
    retry_after_limit_seconds: Annotated[float, Field(gt=0, le=14 * DAY_SECONDS)] = 86_400.0

    @field_validator("receiver_ca_file")
    @classmethod
    def _check_ca_file(cls, value: Path | None) -> Path | None:
        if value is not None:
            try:
                ssl.create_default_context(cafile=value)
            except (OSError, ValueError):  # ssl.SSLError is an OSError
                raise ValueError("must be a readable file with certificates in PEM form") from None
        return value

    @model_validator(mode="after")
    def _check_times(self) -> Self:
        needed = (
            self.database_timeout_seconds
            + self.request_timeout_seconds
            + self.result_timeout_seconds
        )
        if needed >= self.lease_seconds:
            raise ValueError(
                "LEASE_SECONDS must be longer than DATABASE_TIMEOUT_SECONDS,"
                " REQUEST_TIMEOUT_SECONDS and RESULT_TIMEOUT_SECONDS together"
            )
        if self.shutdown_seconds() >= self.shutdown_grace_seconds:
            raise ValueError(
                "SHUTDOWN_GRACE_SECONDS must be longer than RESULT_TIMEOUT_SECONDS, plus the longer"
                " one of REQUEST_TIMEOUT_SECONDS and DATABASE_TIMEOUT_SECONDS, plus"
                f" {CLOSE_SECONDS} for closing connections"
            )
        if self.connect_timeout_seconds > self.request_timeout_seconds:
            raise ValueError(
                "CONNECT_TIMEOUT_SECONDS must not be longer than REQUEST_TIMEOUT_SECONDS"
            )
        return self

    @model_validator(mode="after")
    def _check_backoff(self) -> Self:
        if self.backoff_base_seconds > self.backoff_max_seconds:
            raise ValueError("BACKOFF_BASE_SECONDS must not be more than BACKOFF_MAX_SECONDS")
        longest = self.backoff_max_seconds * (1 + self.backoff_jitter)
        # Equal is fine, as with the defaults, so allow for the rounding of floats.
        if self.retry_after_limit_seconds < longest - 0.001:
            raise ValueError(
                "RETRY_AFTER_LIMIT_SECONDS must be at least BACKOFF_MAX_SECONDS with the full"
                " BACKOFF_JITTER added"
            )
        return self

    @model_validator(mode="after")
    def _check_limits(self) -> Self:
        if self.max_in_flight_per_endpoint > self.max_in_flight_per_customer:
            raise ValueError(
                "MAX_IN_FLIGHT_PER_ENDPOINT must not be more than MAX_IN_FLIGHT_PER_CUSTOMER"
            )
        return self

    def one_customer_can_fill_it(self) -> bool:
        """Not a mistake, for example with many small workers, but worth a warning."""
        return self.max_in_flight_per_customer >= self.send_slots

    def shutdown_seconds(self) -> float:
        """The longest time that a clean shutdown can take."""
        started = max(self.request_timeout_seconds, self.database_timeout_seconds)
        return started + self.result_timeout_seconds + CLOSE_SECONDS


def _split(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


def decode_encryption_key(value: SecretStr) -> bytes:
    try:
        key = base64.b64decode(value.get_secret_value(), validate=True)
    except (binascii.Error, ValueError):
        raise ValueError("must be standard base64") from None
    if len(key) != ENCRYPTION_KEY_BYTES:
        raise ValueError(f"must be {ENCRYPTION_KEY_BYTES} bytes, encoded as base64")
    return key


def load_settings[SettingsT: BaseSettings](settings_type: type[SettingsT]) -> SettingsT:
    """Read settings from the environment, with an error that is safe to print."""
    try:
        return settings_type()
    except ValidationError as error:
        problems = [
            # An error about several settings has no location. Its message names them.
            f"  {ENV_PREFIX}{str(item['loc'][0]).upper()}: {item['msg']}"
            if item["loc"]
            else f"  {item['msg']}"
            for item in error.errors(include_input=False, include_context=False, include_url=False)
        ]
    raise ConfigurationError("Invalid configuration:\n" + "\n".join(problems))
