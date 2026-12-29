"""Tells whether the service can reach Postgres."""

import asyncio
import logging

from sqlalchemy.ext.asyncio import AsyncEngine

from webhook_relay.database import DATABASE_ERRORS
from webhook_relay.repositories import health

logger = logging.getLogger(__name__)


class ReadinessService:
    def __init__(self, engine: AsyncEngine, timeout_seconds: float) -> None:
        self._engine = engine
        self._timeout_seconds = timeout_seconds
        self._checks: set[asyncio.Task[bool]] = set()

    async def is_ready(self) -> bool:
        """Run a real query. One timeout covers getting a connection and the query.

        The check runs in its own task. After a timeout it is cancelled, which discards its
        connection instead of returning it to the pool. That cleanup can also hang for a moment, so
        the caller does not wait for it.
        """
        check = asyncio.create_task(self._check())
        self._checks.add(check)
        check.add_done_callback(self._checks.discard)
        try:
            done, _ = await asyncio.wait({check}, timeout=self._timeout_seconds)
        except asyncio.CancelledError:
            check.cancel()
            raise
        if not done:
            check.cancel()
            logger.warning("Readiness check timed out")
            return False
        return check.result()

    async def _check(self) -> bool:
        try:
            async with self._engine.connect() as connection:
                await health.ping(connection)
        except DATABASE_ERRORS as error:
            logger.warning("Readiness check failed: %s", type(error).__name__)
            return False
        return True
