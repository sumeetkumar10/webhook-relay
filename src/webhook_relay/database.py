"""Creates and closes the database engine."""

import asyncio
import logging
from collections.abc import Awaitable, Callable

import asyncpg
from sqlalchemy import URL
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from webhook_relay.errors import DatabaseUnavailableError
from webhook_relay.settings import DatabaseSettings

CONNECT_TIMEOUT_SECONDS = 5

# SQLAlchemy does not wrap errors that happen while connecting, such as a wrong password.
DATABASE_ERRORS: tuple[type[Exception], ...] = (
    OSError,
    SQLAlchemyError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
)

# Postgres refuses or ends a connection for a reason that should pass: connection errors (class 08),
# too many connections, shutdown, crash of another process, and starting up.
UNAVAILABLE_SQLSTATE_CLASS = "08"
UNAVAILABLE_SQLSTATES = frozenset({"53300", "57P01", "57P02", "57P03"})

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


class Database:
    """Runs the transactions of the services."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def transaction[T](self, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        """Run the work in one transaction and commit it.

        Raises DatabaseUnavailableError if Postgres is the problem. All other errors stay as they
        are, because they are mistakes in our data or code.
        """
        try:
            async with self._sessions.begin() as session:
                return await work(session)
        except DATABASE_ERRORS as error:
            if not _is_unavailable(error):
                raise
            logger.warning("Postgres is not available: %s", type(error).__name__)
            raise DatabaseUnavailableError("The database is not available") from error


def _is_unavailable(error: Exception) -> bool:
    # OSError includes refused connections and TimeoutError.
    if isinstance(error, OSError | PoolTimeoutError):
        return True
    if isinstance(error, DBAPIError) and error.connection_invalidated:
        return True
    cause = error.orig if isinstance(error, DBAPIError) else error
    sqlstate = getattr(cause, "sqlstate", None) or ""
    return sqlstate in UNAVAILABLE_SQLSTATES or sqlstate.startswith(UNAVAILABLE_SQLSTATE_CLASS)
