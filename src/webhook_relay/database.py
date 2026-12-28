"""Creates and closes the database engine."""

import asyncio
import logging

import asyncpg
from sqlalchemy import URL
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from webhook_relay.settings import DatabaseSettings

CONNECT_TIMEOUT_SECONDS = 5

# SQLAlchemy does not wrap errors that happen while connecting, such as a wrong password.
DATABASE_ERRORS: tuple[type[Exception], ...] = (
    OSError,
    SQLAlchemyError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
)

logger = logging.getLogger(__name__)


def create_engine(settings: DatabaseSettings) -> AsyncEngine:
    url = URL.create(
        "postgresql+asyncpg",
        username=settings.database_user,
        password=settings.database_password.get_secret_value(),
        host=settings.database_host,
        port=settings.database_port,
        database=settings.database_name,
    )
    return create_async_engine(
        url,
        hide_parameters=True,
        pool_pre_ping=True,
        connect_args={"timeout": CONNECT_TIMEOUT_SECONDS},
    )


async def close_engine(engine: AsyncEngine, timeout_seconds: float) -> None:
    """Close all pooled connections, without waiting forever for a Postgres that hangs."""
    try:
        async with asyncio.timeout(timeout_seconds):
            await engine.dispose()
    except TimeoutError:
        logger.warning("Closing the database connections timed out")
