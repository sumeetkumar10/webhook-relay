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


def create_engine(settings: DatabaseSettings, max_connections: int | None = None) -> AsyncEngine:
    """Without a maximum, SQLAlchemy keeps up to 5 connections and opens up to 10 more."""
    url = URL.create(
        "postgresql+asyncpg",
        username=settings.database_user,
        password=settings.database_password.get_secret_value(),
        host=settings.database_host,
        port=settings.database_port,
        database=settings.database_name,
    )
    pool = {} if max_connections is None else {"pool_size": max_connections, "max_overflow": 0}
    return create_async_engine(
        url,
        **pool,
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

    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], timeout_seconds: float | None = None
    ) -> None:
        self._sessions = sessions
        self._timeout_seconds = timeout_seconds
        self._running: set[asyncio.Task[object]] = set()

    async def transaction[T](self, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        """Run the work in one transaction and commit it.

        One time limit covers everything: waiting for a connection, connecting, the pre-ping, every
        query and the commit. When it passes, the connection is closed and never used again.

        Raises DatabaseUnavailableError if Postgres is the problem. All other errors stay as they
        are, because they are mistakes in our data or code.
        """
        try:
            return await self._run_in_time(work)
        except DATABASE_ERRORS as error:
            if not _is_unavailable(error):
                raise
            logger.warning("Postgres is not available: %s", type(error).__name__)
            raise DatabaseUnavailableError("The database is not available") from error

    async def _run_in_time[T](self, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        # A separate task, because closing a connection that hangs also takes time. The caller gets
        # its answer at the limit, and the task cleans up behind it.
        task = asyncio.create_task(self._run(work))
        self._running.add(task)
        task.add_done_callback(self._forget)
        try:
            done, _ = await asyncio.wait({task}, timeout=self._timeout_seconds)
        except asyncio.CancelledError:
            task.cancel()
            raise
        if not done:
            task.cancel()
            raise TimeoutError
        return task.result()

    def _forget(self, task: asyncio.Task[object]) -> None:
        self._running.discard(task)
        if not task.cancelled():
            # Marks an error as seen, or asyncio complains if closing a dead connection failed.
            task.exception()

    async def _run[T](self, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        # Not "async with self._sessions.begin()": it always waits for its commit or rollback to
        # end, even when cancelled, so it would hang together with Postgres.
        session = self._sessions()
        try:
            result = await work(session)
            await session.commit()
        except asyncio.CancelledError:
            await session.invalidate()
            raise
        except BaseException:
            await session.close()
            raise
        await session.close()
        return result


def _is_unavailable(error: Exception) -> bool:
    # OSError includes refused connections and TimeoutError.
    if isinstance(error, OSError | PoolTimeoutError):
        return True
    if isinstance(error, DBAPIError) and error.connection_invalidated:
        return True
    cause = error.orig if isinstance(error, DBAPIError) else error
    sqlstate = getattr(cause, "sqlstate", None) or ""
    return sqlstate in UNAVAILABLE_SQLSTATES or sqlstate.startswith(UNAVAILABLE_SQLSTATE_CLASS)
