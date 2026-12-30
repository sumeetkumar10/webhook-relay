"""All configuration. No other module reads the environment."""

import base64
import binascii
from typing import Annotated

from pydantic import Field, SecretStr, ValidationError, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from webhook_relay.url_policy import Receiver, UrlPolicy, parse_receiver

ENV_PREFIX = "WEBHOOK_RELAY_"
ENCRYPTION_KEY_BYTES = 32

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


class ApiSettings(DatabaseSettings):
    """What the API needs on top of the database settings."""

    encryption_key: SecretStr
    # Both lists are comma-separated in the environment.
    allowed_endpoint_ports: Annotated[frozenset[Port], NoDecode] = frozenset({443})
    receiver_allowlist: Annotated[frozenset[Receiver], NoDecode] = frozenset()
    max_active_endpoints: Annotated[int, Field(ge=1, le=1000)] = 20
    # Both apply to every request body, not only to events.
    max_payload_bytes: Annotated[int, Field(ge=1, le=1024 * 1024)] = 256 * 1024
    body_timeout_seconds: Annotated[float, Field(gt=0, le=60)] = 10.0
    # For one transaction. A request has at most two: the API key check, then its own work.
    database_timeout_seconds: Annotated[float, Field(gt=0, le=60)] = 5.0
    readiness_timeout_seconds: Annotated[float, Field(gt=0, le=60)] = 2.0
    shutdown_timeout_seconds: Annotated[float, Field(gt=0, le=60)] = 5.0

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
            f"  {ENV_PREFIX}{str(item['loc'][0]).upper()}: {item['msg']}"
            for item in error.errors(include_input=False, include_context=False, include_url=False)
        ]
    raise ConfigurationError("Invalid configuration:\n" + "\n".join(problems))
