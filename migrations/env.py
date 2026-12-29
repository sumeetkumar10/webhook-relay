"""Runs migrations against the configured database."""

import asyncio
import sys

from alembic import context
from sqlalchemy import Connection

from webhook_relay.database import create_engine
from webhook_relay.logging import configure_logging
from webhook_relay.models import Base
from webhook_relay.settings import ConfigurationError, DatabaseSettings, load_settings


def _settings() -> DatabaseSettings:
    # Tests pass the settings of their own temporary database.
    given: DatabaseSettings | None = context.config.attributes.get("database_settings")
    if given is not None:
        return given
    configure_logging()
    try:
        return load_settings(DatabaseSettings)
    except ConfigurationError as error:
        sys.exit(str(error))


def _run(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=Base.metadata)
    with context.begin_transaction():
        context.run_migrations()


async def _migrate() -> None:
    engine = create_engine(_settings())
    try:
        async with engine.connect() as connection:
            await connection.run_sync(_run)
    finally:
        await engine.dispose()


if context.is_offline_mode():
    sys.exit("Offline migrations are not supported")
asyncio.run(_migrate())
