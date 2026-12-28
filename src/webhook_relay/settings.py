"""All configuration. No other module reads the environment."""

import base64
import binascii
from typing import Annotated

from pydantic import Field, SecretStr, ValidationError, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ENV_PREFIX = "WEBHOOK_RELAY_"
ENCRYPTION_KEY_BYTES = 32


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
    readiness_timeout_seconds: Annotated[float, Field(gt=0, le=60)] = 2.0
    shutdown_timeout_seconds: Annotated[float, Field(gt=0, le=60)] = 5.0

    @field_validator("encryption_key")
    @classmethod
    def _check_encryption_key(cls, value: SecretStr) -> SecretStr:
        decode_encryption_key(value)
        return value

    def encryption_key_bytes(self) -> bytes:
        return decode_encryption_key(self.encryption_key)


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
